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

import argparse
from unittest import mock

import testtools

from zunclient import api_versions
from zunclient.common import exec_cli
from zunclient.common import file_transfer
from zunclient.common import terminal
from zunclient import exceptions


class ExecuteTest(testtools.TestCase):

    @mock.patch.object(exec_cli, 'sys')
    def test_exec_streams_output_without_a_terminal(
            self, streams: mock.Mock) -> None:
        client = mock.Mock()
        manager = client.containers
        manager.api_version = api_versions.APIVersion('1.42')
        manager.execute_stream.return_value = 3
        args = argparse.Namespace(container='box', command=['ls', '/missing'],
                                  interactive=False, tty=False)

        self.assertEqual(3, exec_cli.execute(client, args))
        manager.execute_stream.assert_called_once_with(
            'box', ['ls', '/missing'], stdin=None,
            stdout=streams.stdout.buffer, stderr=streams.stderr.buffer)

    @mock.patch.object(exec_cli, 'sys')
    def test_interactive_warns_only_for_terminal_input(
            self, streams: mock.Mock) -> None:
        client = mock.Mock()
        client.containers.api_version = api_versions.APIVersion('1.42')
        args = argparse.Namespace(container='box', command=['sh'],
                                  interactive=True, tty=False)

        streams.stdin.isatty.return_value = False
        exec_cli.execute(client, args)
        streams.stderr.write.assert_not_called()

        streams.stdin.isatty.return_value = True
        exec_cli.execute(client, args)
        streams.stderr.write.assert_any_call(
            'WARNING: Forwarding stdin without a terminal. '
            'Use -it for an interactive shell.')

    @mock.patch.object(terminal, 'select')
    @mock.patch.object(terminal.Terminal, 'setup_tty')
    def test_interactive_polls_stdin_without_raw_mode(
            self, setup_tty: mock.Mock, select: mock.Mock) -> None:
        client = mock.Mock()
        manager = client.containers
        manager.api_version = api_versions.APIVersion('1.42')
        args = argparse.Namespace(container='box', command=['cat'],
                                  interactive=True, tty=False)
        select.select.return_value = ([], [], [])

        exec_cli.execute(client, args)

        options = manager.execute_stream.call_args.kwargs
        self.assertFalse(options.get('tty'))
        self.assertIsNone(options.get('sizes'))
        self.assertIsNone(options['stdin'].read1(1))
        setup_tty.assert_not_called()

    @mock.patch.object(terminal.Terminal, 'tty_size', return_value=(24, 80))
    def test_tty_without_stdin(self, tty_size: mock.Mock) -> None:
        client = mock.Mock()
        manager = client.containers
        manager.api_version = api_versions.APIVersion('1.42')
        args = argparse.Namespace(container='box', command=['stty', 'size'],
                                  interactive=False, tty=True)

        exec_cli.execute(client, args)

        options = manager.execute_stream.call_args.kwargs
        self.assertTrue(options['tty'])
        self.assertIsNone(options['stdin'])
        self.assertEqual((80, 24), options['sizes'].get_nowait())

    @mock.patch.object(terminal, 'signal')
    @mock.patch.object(terminal.Terminal, 'tty_size')
    @mock.patch.object(exec_cli, 'sys')
    def test_interactive_tty_forwards_terminal_sizes(
            self, streams: mock.Mock, tty_size: mock.Mock,
            signal: mock.Mock) -> None:
        client = mock.Mock()
        manager = client.containers
        manager.api_version = api_versions.APIVersion('1.42')
        args = argparse.Namespace(container='box', command=['sh'],
                                  interactive=True, tty=True)
        tty_size.side_effect = [(24, 80), (40, 120)]

        def shell(container, command, *, tty, sizes, stdin, stdout,
                  stderr) -> int:
            self.assertEqual('box', container)
            self.assertEqual(['sh'], command)
            self.assertTrue(tty)
            self.assertIsNotNone(stdin)
            self.assertIs(streams.stdout.buffer, stdout)
            self.assertIs(streams.stderr.buffer, stderr)
            self.assertEqual((80, 24), sizes.get_nowait())
            resize = signal.signal.call_args.args[1]
            resize(signal.SIGWINCH, None)
            self.assertEqual((120, 40), sizes.get_nowait())
            return 23

        manager.execute_stream.side_effect = shell
        self.assertEqual(23, exec_cli.execute(client, args))
        signal.signal.assert_called_with(
            signal.SIGWINCH, signal.signal.return_value)

    @mock.patch.object(exec_cli.websocketclient, 'do_exec')
    def test_interactive_before_api_1_42(self, do_exec: mock.Mock) -> None:
        client = mock.Mock()
        manager = client.containers
        manager.api_version = api_versions.APIVersion('1.41')
        args = argparse.Namespace(container='box', command=['sh'],
                                  interactive=True, tty=False)
        manager.execute.return_value = {
            'proxy_url': 'wss://proxy', 'exec_id': 'session'}

        exec_cli.execute(client, args)

        manager.execute.assert_called_once_with(
            'box', command='"sh"', interactive=True, run=False)
        do_exec.assert_called_once_with(
            client, 'wss://proxy', 'box', 'session', mock.ANY, mock.ANY)

    def test_tty_requires_api_1_42(self) -> None:
        client = mock.Mock()
        client.containers.api_version = api_versions.APIVersion('1.41')
        args = argparse.Namespace(container='box', command=['sh'],
                                  interactive=False, tty=True)

        self.assertRaises(exceptions.CommandError, exec_cli.execute,
                          client, args)
        client.containers.execute.assert_not_called()


class CopyTest(testtools.TestCase):

    @mock.patch.object(file_transfer, 'download')
    def test_download_returns_tar_exit_code(self, download: mock.Mock) -> None:
        manager = mock.Mock(api_version=api_versions.APIVersion('1.42'))
        download.side_effect = exceptions.CommandFailed(
            'x', ['tar'], 2, stdout=b'', stderr=b'')

        result = exec_cli.copy(manager, 'x:/docs', 'downloads', 'zun cp')

        download.assert_called_once_with(mock.ANY, 'x', '/docs', 'downloads')
        self.assertEqual(2, result)

    @mock.patch('sys.stderr')
    def test_upload_forwards_tar_diagnostics(self, stderr: mock.Mock) -> None:
        manager = mock.Mock(api_version=api_versions.APIVersion('1.42'))

        def missing_destination(id, args, *, stdin, stderr, cancel) -> int:
            self.assertEqual('x', id)
            self.assertEqual('/missing', args[-1])
            stderr.write(b'tar: /missing: No such directory\n')
            return 2

        manager.execute_stream.side_effect = missing_destination
        exec_cli.copy(manager, __file__, 'x:/missing', 'zun cp')

        stderr.buffer.write.assert_called_once_with(
            b'tar: /missing: No such directory\n')
