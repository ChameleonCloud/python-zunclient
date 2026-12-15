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
    """Apply tarfile's data filter while preserving container symlinks."""
    if member.issym():
        # Container images often contain symlinks to absolute paths,
        # such as /etc/localtime -> /usr/share/zoneinfo/Etc/UTC.
        # data_filter would reject these. Substitute "." so it checks
        # where the link will be created, then restore the original
        # target. tarfile checks each later member before extraction
        # and rejects writes through the link that would leave dest_path.
        orig_linkname = member.linkname
        checked = tarfile.data_filter(member.replace(linkname="."), dest_path)
        return checked.replace(linkname=orig_linkname)

    return tarfile.data_filter(member, dest_path)
