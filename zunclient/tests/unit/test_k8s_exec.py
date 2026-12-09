#    Licensed under the Apache License, Version 2.0 (the "License"); you may
#    not use this file except in compliance with the License. You may obtain
#    a copy of the License at
#
#         http://www.apache.org/licenses/LICENSE-2.0
#
#    Unless required by applicable law or agreed to in writing, software
#    distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
#    WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
#    License for the specific language governing permissions and limitations
#    under the License.

from unittest import mock

import testtools
import websocket

from zunclient.common.websocketclient import k8s_exec


BINARY = websocket.ABNF.OPCODE_BINARY

# Messages as Kubernetes sends them: a channel byte, then the payload. The
# Status JSON has the form written by writeStatus and codeExitToStatusError
# in k8s.io/apiserver/pkg/util/proxy.
OUT = (BINARY, b'\x01out\n')
ERR = (BINARY, b'\x02err\n')
SUCCESS = (BINARY, b'\x03{"metadata":{},"status":"Success"}')
EXIT_3 = (BINARY, b'\x03{"metadata":{},"status":"Failure","message":'
                  b'"command terminated with non-zero exit code: error '
                  b'executing command [sh -c exit 3], exit code 3",'
                  b'"reason":"NonZeroExitCode","details":{"causes":'
                  b'[{"reason":"ExitCode","message":"3"}]}}')
INTERNAL_ERROR = (BINARY, b'\x03{"metadata":{},"status":"Failure","message":'
                          b'"Internal error occurred: executable file not '
                          b'found","reason":"InternalError","details":'
                          b'{"causes":[{"message":"executable file not '
                          b'found"}]},"code":500}')
CLOSE = (websocket.ABNF.OPCODE_CLOSE, b'\x03\xe8')  # close code 1000


PING = (websocket.ABNF.OPCODE_PING, b'')


class FakeWebSocket(object):
    """recv_data returns the given messages in order, raising any errors.

    sent records each message sent. pending is how many bytes TLS holds,
    as the socket's pending() reports it, for each call in turn.
    """

    def __init__(self, messages, pending=()):
        self.messages = list(messages)
        self.sent = []
        self.closed = False
        self.shut_down = False
        self.send_error = None
        self.sock = mock.Mock()
        self.sock.pending.side_effect = list(pending) + [0] * 100

    def recv_data(self, control_frame=False):
        message = self.messages.pop(0)
        if isinstance(message, Exception):
            raise message
        return message

    def send(self, data, opcode):
        if self.send_error:
            raise self.send_error
        self.sent.append((opcode, data))

    def fileno(self):
        return 7

    def close(self):
        self.closed = True

    def shutdown(self):
        self.shut_down = True


class ConnectTest(testtools.TestCase):

    @mock.patch('websocket.create_connection')
    def test_asks_for_v5_protocol(self, create_connection):
        session = k8s_exec.connect('wss://proxy.example:6784/?token=t')
        create_connection.assert_called_once_with(
            'wss://proxy.example:6784/?token=t',
            subprotocols=['v5.channel.k8s.io'], timeout=30)
        self.assertIs(create_connection.return_value, session._ws)

    @mock.patch('websocket.create_connection')
    def test_timeout_applies_to_connecting_only(self, create_connection):
        k8s_exec.connect('wss://proxy.example:6784/?token=t')
        create_connection.return_value.settimeout.assert_called_once_with(
            None)


class ExecSessionTest(testtools.TestCase):

    def test_stdout_stderr_and_exit_code(self):
        ws = FakeWebSocket([OUT, ERR, EXIT_3, CLOSE])
        session = k8s_exec.ExecSession(ws)
        stdout, stderr = session.read_all()
        self.assertEqual(b'out\n', stdout)
        self.assertEqual(b'err\n', stderr)
        self.assertEqual(3, session.exit_code)

    def test_success_is_exit_code_0(self):
        session = k8s_exec.ExecSession(FakeWebSocket([SUCCESS, CLOSE]))
        self.assertEqual((b'', b''), session.read_all())
        self.assertEqual(0, session.exit_code)

    def test_close_without_status_raises(self):
        session = k8s_exec.ExecSession(FakeWebSocket([OUT, CLOSE]))
        e = self.assertRaises(k8s_exec.SessionError, session.read_all)
        self.assertIsNone(e.status)
        self.assertEqual('closed with code 1000', e.reason)
        self.assertIsNone(session.exit_code)

    def test_close_reason_is_kept(self):
        session = k8s_exec.ExecSession(FakeWebSocket([
            (websocket.ABNF.OPCODE_CLOSE, b'\x03\xf3backend gone')]))
        e = self.assertRaises(k8s_exec.SessionError, session.read_all)
        self.assertEqual('closed with code 1011: backend gone', e.reason)

    def test_lost_connection_raises(self):
        for error in (websocket.WebSocketConnectionClosedException('gone'),
                      ConnectionResetError('reset')):
            session = k8s_exec.ExecSession(FakeWebSocket([error]))
            e = self.assertRaises(k8s_exec.SessionError, session.read_all)
            self.assertEqual(repr(error), e.reason)
            self.assertIn(str(error), str(e))

    def test_kubernetes_failure_raises_with_status(self):
        session = k8s_exec.ExecSession(FakeWebSocket([INTERNAL_ERROR, CLOSE]))
        e = self.assertRaises(k8s_exec.SessionError, session.read_all)
        self.assertEqual('InternalError', e.status['reason'])
        self.assertIn('executable file not found', str(e))

    def test_unreadable_exit_code_raises(self):
        session = k8s_exec.ExecSession(FakeWebSocket([
            (BINARY, EXIT_3[1].replace(b'"3"', b'"three"')), CLOSE]))
        self.assertRaises(k8s_exec.SessionError, session.read_all)

    def test_unreadable_status_raises(self):
        session = k8s_exec.ExecSession(FakeWebSocket([
            (BINARY, b'\x03not json'), CLOSE]))
        e = self.assertRaises(k8s_exec.SessionError, session.read_all)
        self.assertIsNone(e.status)

    def test_close(self):
        ws = FakeWebSocket([])
        session = k8s_exec.ExecSession(ws)
        session.close()
        self.assertTrue(ws.closed)
        self.assertTrue(ws.shut_down)
        self.assertTrue(session.closed)
        e = self.assertRaises(k8s_exec.SessionError, session.wait)
        self.assertEqual('closed by the caller', e.reason)

    def test_close_after_server_closed_releases_socket(self):
        ws = FakeWebSocket([SUCCESS, CLOSE])
        session = k8s_exec.ExecSession(ws)
        self.assertEqual(0, session.wait())
        session.close()
        self.assertTrue(ws.shut_down)
        self.assertEqual(0, session.exit_code)

    def test_context_manager_closes(self):
        ws = FakeWebSocket([])
        with k8s_exec.ExecSession(ws) as session:
            self.assertEqual(7, session.fileno())
        self.assertTrue(ws.closed)


class SessionInputTest(testtools.TestCase):

    def test_send_input_close_stdin_and_resize(self):
        ws = FakeWebSocket([])
        session = k8s_exec.ExecSession(ws)
        session.resize(80, 24)
        session.send_input(b'ls\n')
        session.send_input(b'')
        session.close_stdin()
        session.close_stdin()
        self.assertEqual([
            (BINARY, b'\x04{"Width": 80, "Height": 24}'),
            (BINARY, b'\x00ls\n'),
            (BINARY, b'\xff\x00'),
        ], ws.sent)

    def test_send_input_after_close_stdin_raises(self):
        session = k8s_exec.ExecSession(FakeWebSocket([]))
        session.close_stdin()
        self.assertRaises(ValueError, session.send_input, b'x')

    def test_sending_on_an_ended_session_raises_broken_pipe(self):
        ws = FakeWebSocket([])
        ws.send_error = websocket.WebSocketConnectionClosedException('gone')
        session = k8s_exec.ExecSession(ws)
        self.assertRaises(BrokenPipeError, session.send_input, b'x')
        self.assertRaises(BrokenPipeError, session.resize, 80, 24)
        # Closing stdin on an ended session is not an error.
        session.close_stdin()


class SessionReadReadyTest(testtools.TestCase):

    def test_returns_output_without_waiting_for_more(self):
        # One message is readable; the next one must not be read.
        session = k8s_exec.ExecSession(FakeWebSocket([OUT, ERR]))
        self.assertEqual([(k8s_exec.STDOUT, b'out\n')], session.read_ready())

    def test_drains_what_tls_holds(self):
        ws = FakeWebSocket([OUT, ERR, OUT], pending=[5, 0])
        session = k8s_exec.ExecSession(ws)
        self.assertEqual([(k8s_exec.STDOUT, b'out\n'),
                          (k8s_exec.STDERR, b'err\n')],
                         session.read_ready())
        self.assertEqual([OUT], ws.messages)

    def test_ping_returns_nothing_without_blocking(self):
        session = k8s_exec.ExecSession(FakeWebSocket([PING, OUT]))
        self.assertEqual([], session.read_ready())
        self.assertFalse(session.closed)

    def test_end_of_session_sets_exit_code(self):
        session = k8s_exec.ExecSession(FakeWebSocket([EXIT_3, CLOSE]))
        self.assertEqual([], session.read_ready())
        self.assertFalse(session.closed)
        self.assertEqual([], session.read_ready())
        self.assertTrue(session.closed)
        self.assertEqual(3, session.exit_code)
        self.assertEqual([], session.read_ready())


class SessionWaitTest(testtools.TestCase):

    def test_discards_output_and_returns_exit_code(self):
        session = k8s_exec.ExecSession(
            FakeWebSocket([OUT, PING, ERR, EXIT_3, CLOSE]))
        self.assertEqual(3, session.wait())
        self.assertTrue(session.closed)

    def test_raises_without_exit_code(self):
        session = k8s_exec.ExecSession(FakeWebSocket([OUT, CLOSE]))
        e = self.assertRaises(k8s_exec.SessionError, session.wait)
        self.assertEqual('closed with code 1000', e.reason)

    def test_read_all_skips_pings(self):
        session = k8s_exec.ExecSession(
            FakeWebSocket([PING, OUT, PING, SUCCESS, CLOSE]))
        self.assertEqual((b'out\n', b''), session.read_all())
