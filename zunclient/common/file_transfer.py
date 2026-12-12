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

"""Copying files between a container and the local filesystem."""

import tarfile


def download_filter(member, dest_path):
    # The 'tar' filter keeps symlinks that point outside dest_path, which a
    # container's files often have, but only 'data' checks where a hard
    # link points.
    if member.islnk():
        return tarfile.data_filter(member, dest_path)
    return tarfile.tar_filter(member, dest_path)
