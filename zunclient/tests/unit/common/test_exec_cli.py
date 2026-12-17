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

from unittest import mock

import testtools

from zunclient import api_versions
from zunclient.common import exec_cli
from zunclient.common import file_transfer
from zunclient import exceptions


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
