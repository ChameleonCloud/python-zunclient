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

import os
import tarfile
from unittest import mock

import testtools

from zunclient import api_versions
from zunclient.osc.v1 import containers
from zunclient.tests.unit import utils


class CopyContainerTest(testtools.TestCase):

    def test_cp_applies_download_filter(self):
        download_dir = self.useFixture(utils.DownloadDir())
        app = mock.Mock()
        cmd = containers.CopyContainer(app, None)
        archive = utils.tar_archive(
            utils.symlink('link', '/fake/absolute/target'),
            utils.member('../outside.txt', b'PWNED'))
        client = app.client_manager.container
        client.containers.api_version = api_versions.APIVersion('1.41')
        client.containers.get_archive.return_value = {'data': archive}
        args = cmd.get_parser('cp').parse_args(['x:/f', download_dir.dest])

        self.assertRaises(tarfile.OutsideDestinationError,
                          cmd.take_action, args)
        link = os.path.join(download_dir.dest, 'link')
        self.assertEqual('/fake/absolute/target', os.readlink(link))
        with open(download_dir.outside) as f:
            self.assertEqual('original', f.read())

    def test_cp_returns_copy_exit_code(self) -> None:
        cmd = containers.CopyContainer(mock.Mock(), None)
        args = cmd.get_parser('cp').parse_args(['x:/docs', 'downloads'])
        with mock.patch('zunclient.common.exec_cli.copy', return_value=2):
            self.assertEqual(2, cmd.run(args))
