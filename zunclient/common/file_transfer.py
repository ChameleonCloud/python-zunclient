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
import threading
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
    cancel = threading.Event()

    def receive_archive(writer: BinaryIO) -> int:
        # Close the writer so the reader sees EOF even if execute_stream fails.
        with writer:
            return execute_stream(container, args, stdout=writer,
                                  cancel=cancel)

    with _pipe() as (reader, writer), futures.ThreadPoolExecutor(1) as pool:
        try:
            remote_tar = pool.submit(receive_archive, writer)
            _extract_archive(reader, dest_dir)
        except tarfile.ReadError:
            # If tar failed without sending an archive, report its failure.
            # Only wait for the result once the writer has closed. It may
            # be blocked on a full pipe now that we've stopped reading.
            if not writer.closed or remote_tar.result() == 0:
                raise
        finally:
            # The worker may be waiting for the container to send data
            # or for us to read from a full pipe. Wake it in either case.
            cancel.set()
            reader.close()

    code = remote_tar.result()
    if code:
        raise exceptions.CommandFailed(container, args, code, stdout=b'',
                                       stderr=b'')


def _archive_name(src_path: str) -> str:
    path = os.path.normpath(src_path)  # strip trailing '/'
    # Store only the source name so tar won't recreate its parents.
    name = os.path.basename(path)
    # For '/', the name is empty. Use '.' to extract the contents
    # directly into the destination directory.
    return name or '.'


def _pack_archive(writer: BinaryIO, src_path: str,
                  cancel: threading.Event) -> None:
    source_error = None
    try:
        with writer, tarfile.open(fileobj=writer, mode='w|') as tar:
            try:
                tar.add(src_path, arcname=_archive_name(src_path))
            except Exception as error:
                # Closing the archive can block flushing a full pipe.
                # Interrupt the sender before tarfile tries to flush.
                source_error = error
                cancel.set()
                raise
    except BrokenPipeError:
        # Closing the reader can break that flush. Keep the source error.
        if source_error is not None:
            raise source_error from None
        raise


def upload(execute_stream: Callable[..., int], container: str,
           src_path: str, dest_dir: str) -> None:
    """Copy src_path into dest_dir in the container using a tar stream.

    :param execute_stream: Runs tar in the container, reads the archive
        from the binary stream passed as ``stdin`` and returns tar's exit code.
    :param container: Container name or ID.
    :param src_path: Local file or directory to send.
    :param dest_dir: Existing directory in the container to extract into.
    :returns: ``None`` once the client finishes writing the archive and
        tar exits with code zero.
    """
    # tar reads the archive from stdin (-) and extracts it in dest_dir (-C).
    args = ['tar', 'xf', '-', '-C', dest_dir]
    cancel = threading.Event()

    with _pipe() as (reader, writer), futures.ThreadPoolExecutor(1) as pool:
        # If tar exits early, the worker can block on a full pipe.
        # Close the reader before the pool waits for the worker.
        try:
            with reader:
                local_tar = pool.submit(_pack_archive, writer, src_path,
                                        cancel)
                code = execute_stream(container, args, stdin=reader,
                                      cancel=cancel)
        except futures.CancelledError:
            # Report the local error that interrupted the upload.
            local_tar.result()
            raise

    # tar can extract everything it received even if the client failed
    # to read one of the local files.
    try:
        local_tar.result()
    except BrokenPipeError:
        # If tar failed, report its exit code. Otherwise the broken pipe
        # is the only indication that the upload was incomplete.
        if code == 0:
            raise
    if code:
        raise exceptions.CommandFailed(container, args, code, stdout=b'',
                                       stderr=b'')
