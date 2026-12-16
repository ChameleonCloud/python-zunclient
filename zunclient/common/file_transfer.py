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

from collections.abc import Callable
from collections.abc import Generator
from concurrent import futures
import contextlib
import os
import posixpath
import tarfile
from typing import BinaryIO

from zunclient import exceptions


@contextlib.contextmanager
def _pipe() -> Generator[tuple[BinaryIO, BinaryIO]]:
    """Yield the read and write ends of a pipe as binary files."""
    read_fd, write_fd = os.pipe()
    with (os.fdopen(read_fd, 'rb') as reader,
          os.fdopen(write_fd, 'wb') as writer):
        yield reader, writer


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


def _extract_archive(reader: BinaryIO, dest_dir: str) -> None:
    # A pipe can't seek. Use 'r|' to read the archive in order.
    with tarfile.open(fileobj=reader, mode='r|') as tar:
        tar.extractall(dest_dir, filter=download_filter)  # nosec B202

    # tarfile can stop before it reads all the padding. Keep reading
    # so the writer can't get stuck on a full pipe.
    while reader.read(65536):
        pass


def download(execute_stream: Callable[..., int], container: str,
             src_path: str, dest_dir: str) -> None:
    """Extract a file or directory as tar sends it from the container.

    :param execute_stream: Runs tar in the container, writes the archive
        to the binary stream passed as ``stdout`` and returns tar's exit code.
    :param container: Container name or ID.
    :param src_path: Path to the file or directory in the container.
    :param dest_dir: Local directory to extract the archive into.
    :returns: ``None`` once extraction finishes and tar exits with code zero.
    """
    path = posixpath.normpath(src_path)  # strip trailing '/'
    parent, name = posixpath.split(path)

    # -C tells tar to change to parent before looking up `name`.
    # Passing just `name` keeps the parent directories out of the archive.

    # If path has no directory component, keep tar in its current directory.
    parent = parent or '.'
    # If path is '/', `name` is empty. After -C /, '.' is the root directory.
    name = name or '.'

    # -- tells tar to treat `name` as a path even if it starts with '-'.
    args = ['tar', 'cf', '-', '-C', parent, '--', name]

    def receive_archive(writer: BinaryIO) -> int:
        # Close the writer so the reader sees EOF even if execute_stream fails.
        with writer:
            return execute_stream(container, args, stdout=writer)

    with _pipe() as (reader, writer), futures.ThreadPoolExecutor(1) as pool:
        remote_tar = pool.submit(receive_archive, writer)
        try:
            _extract_archive(reader, dest_dir)
        except tarfile.ReadError:
            # If tar failed without sending an archive, report its failure.
            # Only wait for the result once the writer has closed. It may
            # be blocked on a full pipe now that we've stopped reading.
            if not writer.closed or remote_tar.result() == 0:
                raise
        finally:
            # Release a blocked writer before the pool waits for it.
            reader.close()

    code = remote_tar.result()
    if code:
        raise exceptions.CommandFailed(container, args, code, stdout=b'',
                                       stderr=b'')
