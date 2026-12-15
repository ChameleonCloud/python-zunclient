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

import io
import os
import tarfile

import testtools

from zunclient.common import file_transfer
from zunclient.tests.unit import utils


class DownloadFilterTest(testtools.TestCase):
    """What download_filter keeps from a container, and what it stops."""

    def setUp(self):
        super().setUp()
        self.dir = self.useFixture(utils.DownloadDir())

    def extract(self, *members):
        data = io.BytesIO(utils.tar_archive(*members))
        with tarfile.open(fileobj=data) as tar:
            tar.extractall(self.dir.dest, filter=file_transfer.download_filter)

    def assertSymlink(self, name, target):
        path = os.path.join(self.dir.dest, name)
        self.assertEqual(target, os.readlink(path))

    def test_keeps_symlink_leaving_dest(self):
        self.extract(utils.symlink('link', '../fake/relative/target'))
        self.assertSymlink('link', '../fake/relative/target')

    def test_absolute_name_lands_inside_dest(self):
        # An absolute name inside this test's directory, so that a broken
        # filter writes there, not over a real system file.
        name = os.path.join(self.dir.parent, 'link')
        self.extract(utils.symlink(name, '/fake/absolute/target'))
        self.assertFalse(os.path.lexists(name),
                         'the absolute name was used as given, outside dest')
        self.assertSymlink(name.lstrip('/'), '/fake/absolute/target')

    def test_stops_hard_link_to_kept_symlink(self):
        with self.assertRaises(tarfile.LinkOutsideDestinationError):
            self.extract(
                utils.symlink('link', self.dir.outside),
                utils.hard_link('alias', 'link'),
                utils.member('alias', b'PWNED'))
        with open(self.dir.outside) as f:
            self.assertEqual('original', f.read())
