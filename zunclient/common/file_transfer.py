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
    """Extraction filter for archives downloaded from a container.

    Python's tarfile calls an extractiojn filter on each archive member before
    extracting it. This filter either returns the member, optionally modified,
    or raises and stops extraction. (Any members previously extracted stay.)

    Since 3.14, python's `tarfile.data_filter` prevents specially crafted
    archives from changing files outside of `dest_path`. To prevent this, it
    raises on  any archive member which:
    - would be written outside of dest_path, though an absolute path, a path
     containing '..', or through an existing symlink.
    - is a hardlink or symlink to an absolute path or path outside of `dest_path`
    - is a FIFO or device file.
    It also modifies all members to:
    - ignore file ownership
    - remove removes `setuid` and group or other write permissions.

    Because we are extracting files from a container, the default filter will
    break some common cases. Container images very commonly contain symlinks:
    - /etc/localtime -> /usr/share/zoneinfo/Etc/UTC
    - /etc/alternatives/* -> /usr/bin/...
    - venv/bin/python -> /usr/local/bin/python3

    For this reason, we follow `docker cp`'s pattern and include the symlinks.
    Malicious use is still prevented as extracting files that would write via
    said symlink is still blocked.
    """

    if member.issym():
        orig_linkname = member.linkname
        # Bypass linkname filter only for symlinks, but run all other checks.
        checked = tarfile.data_filter(member.replace(linkname="."), dest_path)
        # return filtered symlink, but restore linkname
        return checked.replace(linkname=orig_linkname)

    return tarfile.data_filter(member, dest_path)
