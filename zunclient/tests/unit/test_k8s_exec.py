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

from concurrent import futures
import io
import json
import queue
import socket
import threading
from unittest import mock

import testtools
import websocket

from zunclient.common.websocketclient import k8s_exec
from zunclient import exceptions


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


class FakeWebSocket(object):
    """recv_data returns the given messages in order, raising any errors."""

    def __init__(self, messages):
        self.messages = list(messages)

    def recv_data(self):
        message = self.messages.pop(0)
        if isinstance(message, Exception):
            raise message
        return message


class ConnectTest(testtools.TestCase):

    @mock.patch('websocket.create_connection')
    def test_asks_for_v5_protocol(self, create_connection):
        session = k8s_exec.connect('wss://proxy.example:6784/?token=t')
        create_connection.assert_called_once_with(
            'wss://proxy.example:6784/?token=t',
            subprotocols=['v5.channel.k8s.io'], enable_multithread=True)
        self.assertIs(create_connection.return_value, session._ws)


class ExecSessionTest(testtools.TestCase):

    def test_stdout_stderr_and_exit_code(self):
        ws = FakeWebSocket([OUT, ERR, EXIT_3, CLOSE])
        session = k8s_exec.ExecSession(ws)
        out, err = io.BytesIO(), io.BytesIO()

        code = session.stream(stdout=out, stderr=err)

        self.assertEqual(b'out\n', out.getvalue())
        self.assertEqual(b'err\n', err.getvalue())
        self.assertEqual(3, code)

    def test_success_is_exit_code_0(self):
        session = k8s_exec.ExecSession(FakeWebSocket([SUCCESS, CLOSE]))
        self.assertEqual(0, session.stream())

    def test_reads_a_prompt_before_input_and_a_reply_after_eof(self):
        ws = mock.Mock()
        sent = queue.Queue()
        ws.send_binary.side_effect = sent.put
        prompt = threading.Event()

        def command():
            yield BINARY, b'\x01ready\n'
            prompt.set()
            self.assertEqual(b'\x00abc', sent.get(timeout=2))
            self.assertEqual(b'\xff\x00', sent.get(timeout=2))
            yield BINARY, b'\x013 bytes\n'
            yield SUCCESS
            yield CLOSE

        ws.recv_data.side_effect = command()
        source = io.BytesIO(b'abc')

        def read_input(size):
            self.assertTrue(prompt.wait(2), 'Timed out waiting for the prompt')
            return source.read1(size)

        stdin = mock.Mock()
        stdin.read1.side_effect = read_input
        stdout = io.BytesIO()
        code = k8s_exec.ExecSession(ws).stream(stdin=stdin, stdout=stdout)

        self.assertEqual(0, code)
        self.assertEqual(b'ready\n3 bytes\n', stdout.getvalue())

    def test_sends_initial_size_and_resizes_while_idle(self):
        ws = mock.Mock()
        sent = queue.Queue()
        ws.send_binary.side_effect = sent.put
        sizes = queue.SimpleQueue()
        sizes.put((80, 24))
        resized = threading.Event()

        def keyboard():
            yield b'stty size\n'
            sizes.put((100, 30))
            sizes.put((120, 40))
            yield None
            self.assertTrue(resized.wait(2), 'Resize needed another keystroke')
            yield b''

        def check_size(columns: int, rows: int) -> None:
            message = sent.get(timeout=2)
            self.assertEqual(b'\x04', message[:1])
            self.assertEqual({'Width': columns, 'Height': rows},
                             json.loads(message[1:]))

        def command():
            check_size(80, 24)
            self.assertEqual(b'\x00stty size\n', sent.get(timeout=2))
            check_size(100, 30)
            check_size(120, 40)
            resized.set()
            self.assertEqual(b'\xff\x00', sent.get(timeout=2))
            yield SUCCESS
            yield CLOSE

        stdin = mock.Mock()
        stdin.read1.side_effect = keyboard()
        ws.recv_data.side_effect = command()
        code = k8s_exec.ExecSession(ws).stream(stdin=stdin, sizes=sizes)
        self.assertEqual(0, code)

    def test_cancel_interrupts_a_blocked_read(self):
        cancel = threading.Event()
        interrupted = threading.Event()
        ws = mock.Mock()
        ws.sock.shutdown.side_effect = lambda how: interrupted.set()

        def receive():
            cancel.set()
            self.assertTrue(interrupted.wait(2), "Still waiting for output")
            raise ConnectionResetError()

        ws.recv_data.side_effect = receive
        session = k8s_exec.ExecSession(ws)
        self.assertRaises(futures.CancelledError, session.stream,
                          cancel=cancel)

    def test_propagates_a_local_input_error(self):
        ws = mock.Mock()
        aborted = threading.Event()
        ws.sock.shutdown.side_effect = lambda how: aborted.set()

        def receive():
            aborted.wait(2)
            return CLOSE

        ws.recv_data.side_effect = receive
        stdin = mock.Mock()
        error = ConnectionResetError('input disconnected')
        stdin.read1.side_effect = error

        session = k8s_exec.ExecSession(ws)
        raised = self.assertRaises(ConnectionResetError, session.stream,
                                   stdin=stdin)
        self.assertIs(error, raised)
        self.assertTrue(aborted.is_set(), 'The receiver was left waiting')

    def test_output_error_interrupts_a_blocked_stdin_write(self):
        sending = threading.Event()
        interrupted = threading.Event()
        ws = mock.Mock()
        ws.sock.shutdown.side_effect = lambda how: interrupted.set()

        def send(data):
            sending.set()
            self.assertTrue(interrupted.wait(2), 'Still sending stdin')
            raise BrokenPipeError()

        def receive():
            self.assertTrue(sending.wait(2), 'No stdin write started')
            return OUT

        ws.send_binary.side_effect = send
        ws.recv_data.side_effect = receive
        output = mock.Mock()
        error = OSError('No space left on device')
        output.write.side_effect = error

        session = k8s_exec.ExecSession(ws)
        raised = self.assertRaises(OSError, session.stream,
                                   stdin=io.BytesIO(b'input'), stdout=output)
        self.assertIs(error, raised)

    def test_status_split_across_two_messages(self):
        ws = FakeWebSocket([
            (BINARY, b'\x03{"status":'),
            (BINARY, b'\x03"Success"}'),
            CLOSE,
        ])
        session = k8s_exec.ExecSession(ws)

        self.assertEqual(0, session.stream())

    def test_short_local_write_fails_even_if_command_succeeded(self):
        ws = FakeWebSocket([SUCCESS, OUT, CLOSE])
        session = k8s_exec.ExecSession(ws)
        out = mock.Mock()
        out.write.return_value = 1

        self.assertRaises(OSError, session.stream, stdout=out)

    def test_close_without_status_raises(self):
        session = k8s_exec.ExecSession(FakeWebSocket([OUT, CLOSE]))
        e = self.assertRaises(exceptions.SessionError, session.stream)
        self.assertIsNone(e.status)
        self.assertEqual('closed with code 1000', e.reason)

    def test_close_reason_is_kept(self):
        session = k8s_exec.ExecSession(FakeWebSocket([
            (websocket.ABNF.OPCODE_CLOSE, b'\x03\xf3backend gone')]))
        e = self.assertRaises(exceptions.SessionError, session.stream)
        self.assertEqual('closed with code 1011: backend gone', e.reason)

    def test_lost_connection_raises(self):
        for error in (websocket.WebSocketConnectionClosedException('gone'),
                      ConnectionResetError('reset')):
            session = k8s_exec.ExecSession(FakeWebSocket([error]))
            e = self.assertRaises(exceptions.SessionError, session.stream)
            self.assertEqual(repr(error), e.reason)
            self.assertIn(str(error), str(e))

    def test_kubernetes_failure_raises_with_status(self):
        session = k8s_exec.ExecSession(FakeWebSocket([INTERNAL_ERROR, CLOSE]))
        e = self.assertRaises(exceptions.SessionError, session.stream)
        self.assertEqual('InternalError', e.status['reason'])
        self.assertIn('executable file not found', str(e))

    def test_unreadable_exit_code_raises(self):
        session = k8s_exec.ExecSession(FakeWebSocket([
            (BINARY, EXIT_3[1].replace(b'"3"', b'"three"')), CLOSE]))
        self.assertRaises(exceptions.SessionError, session.stream)

    def test_unreadable_status_raises(self):
        session = k8s_exec.ExecSession(FakeWebSocket([
            (BINARY, b'\x03not json'), CLOSE]))
        e = self.assertRaises(exceptions.SessionError, session.stream)
        self.assertIsNone(e.status)

    def test_session_calls_websocket_close(self):
        ws = mock.Mock()

        k8s_exec.ExecSession(ws).close()

        ws.close.assert_called_once_with()

    def test_close_releases_socket_when_server_closes_first(self):
        ws = websocket.WebSocket()
        with socket.socket() as sock:
            ws.sock = sock

            # The server has closed the WebSocket, but our socket
            # is still open.
            ws.connected = False

            k8s_exec.ExecSession(ws).close()

            self.assertEqual(-1, sock.fileno(),
                             "The local socket is still open")
