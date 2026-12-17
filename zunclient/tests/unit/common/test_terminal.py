# Licensed under the Apache License, Version 2.0 (the "License"); you may
# not use this file except in compliance with the License. You may obtain
# a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
# WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
# License for the specific language governing permissions and limitations
# under the License.

import fcntl
import os
import struct
import sys
import termios
from unittest import mock

import testtools

from zunclient.common import terminal


class TerminalTest(testtools.TestCase):

    def setUp(self) -> None:
        super().setUp()
        master, slave = os.openpty()
        self.addCleanup(os.close, master)
        stdin = os.fdopen(slave, 'rb')
        self.addCleanup(stdin.close)
        self.patch(sys, 'stdin', stdin)
        self.terminal = terminal.Terminal()

    def test_tty_size_tracks_resizes(self) -> None:
        for size in [(24, 100), (40, 132)]:
            winsize = struct.pack('HHHH', *size, 0, 0)
            fcntl.ioctl(sys.stdin, termios.TIOCSWINSZ, winsize)
            self.assertEqual(size, self.terminal.tty_size(sys.stdin))

    def test_cleanup_after_reading_settings_fails(self) -> None:
        with mock.patch('termios.tcgetattr', side_effect=termios.error):
            self.assertRaises(termios.error, self.terminal.setup_tty)

        self.terminal.restore_tty()

    def test_repeated_setup_restores_original_settings_once(self) -> None:
        original = termios.tcgetattr(sys.stdin)
        self.terminal.setup_tty()
        self.terminal.setup_tty()

        with mock.patch.object(termios, 'tcsetattr') as restore:
            self.terminal.restore_tty()
            self.terminal.restore_tty()

        restore.assert_called_once_with(sys.stdin, termios.TCSADRAIN, original)
