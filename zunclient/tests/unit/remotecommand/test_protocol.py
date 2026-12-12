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

# Status data in the form written by writeStatus and codeExitToStatusError in
# k8s.io/apiserver/pkg/util/proxy.
SUCCESS = b'{"metadata":{},"status":"Success"}'
EXIT_3 = (b'{"metadata":{},"status":"Failure","message":'
          b'"command terminated with non-zero exit code: error '
          b'executing command [sh -c exit 3], exit code 3",'
          b'"reason":"NonZeroExitCode","details":{"causes":'
          b'[{"reason":"ExitCode","message":"3"}]}}')
INTERNAL_ERROR = (b'{"metadata":{},"status":"Failure","message":'
                  b'"Internal error occurred: executable file not '
                  b'found","reason":"InternalError","details":'
                  b'{"causes":[{"message":"executable file not '
                  b'found"}]},"code":500}')


def exit_status(value):
    """A NonZeroExitCode Status whose ExitCode cause is value."""
    return json.dumps({'status': 'Failure', 'reason': 'NonZeroExitCode',
                       'details': {'causes': [{'reason': 'ExitCode',
                                               'message': value}]}}).encode()


def outcome(status, code=protocol.NORMAL_CLOSURE):
    return protocol.outcome(status, code, '')


class TestMessages(testtools.TestCase):

    def test_stdin(self):
        self.assertEqual(b'\x00abc', protocol.stdin_message(b'abc'))

    def test_close_stdin(self):
        self.assertEqual(b'\xff\x00', protocol.CLOSE_STDIN)

    def test_resize(self):
        self.assertEqual(b'\x04{"Width":80,"Height":24}\n',
                         protocol.resize_message(80, 24))

    def test_resize_out_of_range_raises(self):
        self.assertRaises(ValueError, protocol.resize_message, 65536, 24)
        self.assertRaises(ValueError, protocol.resize_message, 80, -1)
        self.assertRaises(ValueError, protocol.resize_message, 80.0, 24)

    def test_split(self):
        self.assertEqual((1, b'out'), protocol.split(b'\x01out'))
        self.assertEqual((1, b''), protocol.split(b'\x01'))

    def test_split_empty_raises(self):
        self.assertRaises(errors.ProtocolError, protocol.split, b'')


class TestOutcome(testtools.TestCase):

    def test_success(self):
        self.assertEqual(0, outcome(SUCCESS))

    def test_exit_code(self):
        self.assertEqual(3, outcome(EXIT_3))

    def test_exit_code_range(self):
        self.assertEqual(255, outcome(exit_status('255')))
        self.assertEqual(7, outcome(exit_status('007')))

    def test_invalid_exit_code_raises(self):
        # Values Go's strconv.ParseUint(s, 10, 8) rejects.
        for value in ('256', '-1', '+1', ' 1', '1_0', '', '٣', 3, None):
            self.assertRaises(errors.ProtocolError, outcome,
                              exit_status(value))

    def test_remote_error(self):
        e = self.assertRaises(errors.RemoteError, outcome, INTERNAL_ERROR)
        self.assertEqual('InternalError', e.reason)
        self.assertEqual('Internal error occurred: executable file not found',
                         e.message)

    def test_status_received_in_parts(self):
        self.assertEqual(3, outcome(bytearray(EXIT_3[:40]) + EXIT_3[40:]))

    def test_close_without_status_is_lost(self):
        for code in (1000, 1006):
            e = self.assertRaises(errors.ConnectionLost, outcome, b'', code)
            self.assertEqual(code, e.code)

    def test_status_then_abnormal_close_keeps_outcome(self):
        self.assertEqual(3, outcome(EXIT_3, 1006))

    def test_partial_status_then_abnormal_close_is_lost(self):
        self.assertRaises(errors.ConnectionLost, outcome, EXIT_3[:40], 1006)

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
            self.assertRaises(errors.ProtocolError, outcome, status)
