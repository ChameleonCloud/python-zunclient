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

import json

import testtools

from zunclient.remotecommand import errors
from zunclient.remotecommand import protocol

# Status messages in the form written by writeStatus and
# codeExitToStatusError in k8s.io/apiserver/pkg/util/proxy.
SUCCESS = b'\x03{"metadata":{},"status":"Success"}'
EXIT_3 = (b'\x03{"metadata":{},"status":"Failure","message":'
          b'"command terminated with non-zero exit code: error '
          b'executing command [sh -c exit 3], exit code 3",'
          b'"reason":"NonZeroExitCode","details":{"causes":'
          b'[{"reason":"ExitCode","message":"3"}]}}')
INTERNAL_ERROR = (b'\x03{"metadata":{},"status":"Failure","message":'
                  b'"Internal error occurred: executable file not '
                  b'found","reason":"InternalError","details":'
                  b'{"causes":[{"message":"executable file not '
                  b'found"}]},"code":500}')


def exit_status(value):
    """A NonZeroExitCode Status message whose ExitCode cause is value."""
    status = {'status': 'Failure', 'reason': 'NonZeroExitCode',
              'details': {'causes': [{'reason': 'ExitCode',
                                      'message': value}]}}
    return b'\x03' + json.dumps(status).encode()


def outcome(*messages, code=protocol.NORMAL_CLOSURE, tty=False):
    session = protocol.Session(stdin=False, tty=tty)
    for message in messages:
        session.receive(message)
    return session.connection_closed(code, '')


class TestActions(testtools.TestCase):

    def test_write_stdin(self):
        session = protocol.Session(stdin=True, tty=False)
        self.assertEqual(b'\x00abc', session.write_stdin(b'abc'))

    def test_close_stdin(self):
        session = protocol.Session(stdin=True, tty=False)
        self.assertEqual(b'\xff\x00', session.close_stdin())

    def test_write_after_close_raises(self):
        session = protocol.Session(stdin=True, tty=False)
        session.close_stdin()
        self.assertRaises(ValueError, session.write_stdin, b'abc')
        self.assertRaises(ValueError, session.close_stdin)

    def test_stdin_actions_without_stdin_raise(self):
        session = protocol.Session(stdin=False, tty=True)
        self.assertRaises(ValueError, session.write_stdin, b'abc')
        self.assertRaises(ValueError, session.close_stdin)

    def test_resize(self):
        session = protocol.Session(stdin=True, tty=True)
        self.assertEqual(b'\x04{"Width":80,"Height":24}\n',
                         session.resize(80, 24))

    def test_resize_without_tty_raises(self):
        session = protocol.Session(stdin=True, tty=False)
        self.assertRaises(ValueError, session.resize, 80, 24)

    def test_resize_out_of_range_raises(self):
        session = protocol.Session(stdin=True, tty=True)
        self.assertRaises(ValueError, session.resize, 65536, 24)
        self.assertRaises(ValueError, session.resize, 80, -1)
        self.assertRaises(ValueError, session.resize, 80.0, 24)


class TestReceive(testtools.TestCase):

    def test_stdout_and_stderr(self):
        session = protocol.Session(stdin=False, tty=False)
        self.assertEqual(protocol.Stdout(b'out'), session.receive(b'\x01out'))
        self.assertEqual(protocol.Stderr(b'err'), session.receive(b'\x02err'))

    def test_stderr_discarded_with_tty(self):
        session = protocol.Session(stdin=False, tty=True)
        self.assertIsNone(session.receive(b'\x02err'))

    def test_unknown_channels_discarded(self):
        session = protocol.Session(stdin=True, tty=True)
        for channel in (0, 4, 5, 255):
            self.assertIsNone(session.receive(bytes([channel]) + b'x'))

    def test_channel_byte_alone_is_no_event(self):
        session = protocol.Session(stdin=False, tty=False)
        self.assertIsNone(session.receive(b'\x01'))

    def test_empty_message_raises(self):
        session = protocol.Session(stdin=False, tty=False)
        self.assertRaises(errors.ProtocolError, session.receive, b'')

    def test_status_is_no_event_until_close(self):
        session = protocol.Session(stdin=False, tty=False)
        self.assertIsNone(session.receive(SUCCESS))


class TestOutcome(testtools.TestCase):

    def test_success(self):
        self.assertEqual(protocol.Exited(0), outcome(SUCCESS))

    def test_exit_code(self):
        self.assertEqual(protocol.Exited(3), outcome(EXIT_3))

    def test_exit_code_range(self):
        self.assertEqual(protocol.Exited(255), outcome(exit_status('255')))
        self.assertEqual(protocol.Exited(7), outcome(exit_status('007')))

    def test_invalid_exit_code_raises(self):
        # Values Go's strconv.ParseUint(s, 10, 8) rejects.
        for value in ('256', '-1', '+1', ' 1', '1_0', '', '٣', 3, None):
            self.assertRaises(errors.ProtocolError, outcome,
                              exit_status(value))

    def test_remote_error(self):
        self.assertEqual(
            protocol.RemoteError(
                'InternalError',
                'Internal error occurred: executable file not found'),
            outcome(INTERNAL_ERROR))

    def test_status_split_across_messages(self):
        self.assertEqual(protocol.Exited(3),
                         outcome(EXIT_3[:40], b'\x03' + EXIT_3[40:]))

    def test_stdout_after_status_still_delivered(self):
        session = protocol.Session(stdin=False, tty=False)
        session.receive(SUCCESS)
        self.assertEqual(protocol.Stdout(b'x'), session.receive(b'\x01x'))

    def test_close_without_status_is_lost(self):
        self.assertEqual(protocol.Lost(1000, ''), outcome())
        self.assertEqual(protocol.Lost(1006, ''), outcome(code=1006))

    def test_status_then_abnormal_close_keeps_outcome(self):
        self.assertEqual(protocol.Exited(3), outcome(EXIT_3, code=1006))

    def test_partial_status_then_abnormal_close_is_lost(self):
        self.assertEqual(protocol.Lost(1006, ''),
                         outcome(EXIT_3[:40], code=1006))

    def test_partial_status_then_normal_close_raises(self):
        self.assertRaises(errors.ProtocolError, outcome, EXIT_3[:40])

    def test_bad_status_raises(self):
        for status in (b'not json', b'[]', b'{"status":"Unknown"}',
                       b'{"status":5}', b'{}',
                       b'{"status":"Failure","reason":"NonZeroExitCode"}',
                       b'{"status":"Failure","reason":"NonZeroExitCode",'
                       b'"details":{"causes":[{"reason":"Other"}]}}',
                       b'{"status":"Failure","reason":"NonZeroExitCode",'
                       b'"details":{"causes":{}}}',
                       b'{"status":"Failure","reason":7}',
                       b'\xff'):
            self.assertRaises(errors.ProtocolError, outcome,
                              b'\x03' + status)

    def test_outcome_returned_once(self):
        session = protocol.Session(stdin=False, tty=False)
        session.receive(SUCCESS)
        self.assertEqual(protocol.Exited(0),
                         session.connection_closed(1000, ''))
        self.assertIsNone(session.connection_closed(1000, ''))
