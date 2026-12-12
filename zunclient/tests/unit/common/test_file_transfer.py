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

    def assertStopsSafely(self, *members):
        utils.assert_stops_safely(
            self, self.dir, lambda: self.extract(*members))

    # Kept: symlinks pointing anywhere, as in container images (for example
    # /etc/localtime -> /usr/share/zoneinfo/Etc/UTC). The targets here are
    # fake: extraction stores them and never follows them.

    def test_keeps_absolute_symlink(self):
        self.extract(utils.symlink('link', '/fake/absolute/target'))
        self.assertSymlink('link', '/fake/absolute/target')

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

    # Stopped: anything that would change a file outside dest.

    def test_stops_writing_through_symlink(self):
        # 'parent' points at the directory that holds outside.txt.
        self.assertStopsSafely(
            utils.symlink('parent', self.dir.parent),
            utils.member('parent/outside.txt', b'PWNED'))

    def test_stops_hard_link_to_outside_file(self):
        self.assertStopsSafely(
            utils.hard_link('alias', '../outside.txt'),
            utils.member('alias', b'PWNED'))

    def test_stops_hard_link_to_kept_symlink(self):
        # The symlink itself is kept, but a hard link to it would be a second
        # name for the file it points at.
        self.assertStopsSafely(
            utils.symlink('link', self.dir.outside),
            utils.hard_link('alias', 'link'),
            utils.member('alias', b'PWNED'))

    def test_stops_fifo(self):
        # A FIFO could hang the download: writing a later file of the same
        # name would block until something reads the FIFO.
        self.assertStopsSafely(
            utils.member('fifo', type=tarfile.FIFOTYPE))
