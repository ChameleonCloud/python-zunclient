# Copyright 2014 NEC Corporation.  All rights reserved.
#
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

from collections.abc import Sequence
from concurrent import futures
import io
import queue
import shlex
import threading
from typing import BinaryIO
from urllib import parse

from zunclient import api_versions
from zunclient.common import base
from zunclient.common import file_transfer
from zunclient.common import utils
from zunclient.common.websocketclient import k8s_exec
from zunclient import exceptions

CREATION_ATTRIBUTES = ['name', 'image', 'command', 'cpu', 'memory',
                       'environment', 'workdir', 'labels', 'image_pull_policy',
                       'restart_policy', 'interactive', 'image_driver',
                       'security_groups', 'hints', 'nets', 'auto_remove',
                       'runtime', 'hostname', 'mounts', 'disk',
                       'availability_zone', 'auto_heal', 'privileged',
                       'exposed_ports', 'healthcheck', 'registry', 'tty',
                       'host', 'device_profiles', 'entrypoint']


class CommandResult:
    """A command that ran in a container and exited.

    :ivar returncode: Integer exit code. Zero means success.
    :ivar stdout: Captured bytes or ``None`` if redirected.
    :ivar stderr: Captured bytes or ``None`` if redirected.
    """

    def __init__(self, container, args, returncode, stdout, stderr):
        self.container = container
        self.args = args
        self.returncode = returncode
        self.stdout = stdout
        self.stderr = stderr

    def __repr__(self):
        return ("<CommandResult container=%s args=%r returncode=%r>"
                % (self.container, self.args, self.returncode))

    def check_returncode(self):
        """Raise CommandFailed if the exit code isn't 0."""
        if self.returncode:
            raise exceptions.CommandFailed(self.container, self.args,
                                           self.returncode, self.stdout,
                                           self.stderr)


class Container(base.Resource):
    def __repr__(self):
        return "<Container %s>" % self._info


class ContainerManager(base.Manager):
    resource_class = Container

    @staticmethod
    def _path(id=None):

        if id:
            return '/v1/containers/%s' % id
        else:
            return '/v1/containers'

    def list(self, marker=None, limit=None, sort_key=None,
             sort_dir=None, all_projects=False, **kwargs):
        """Retrieve a list of containers.

        :param all_projects: Optional, list containers in all projects

        :param marker: Optional, the UUID of a containers, eg the last
                       containers from a previous result set. Return
                       the next result set.
        :param limit: The maximum number of results to return per
                      request, if:

            1) limit > 0, the maximum number of containers to return.
            2) limit param is NOT specified (None), the number of items
               returned respect the maximum imposed by the ZUN API
               (see Zun's api.max_limit option).

        :param sort_key: Optional, field used for sorting.

        :param sort_dir: Optional, direction of sorting, either 'asc' (the
                         default) or 'desc'.

        :returns: A list of containers.

        """
        if limit is not None:
            limit = int(limit)

        filters = utils.common_filters(marker, limit, sort_key,
                                       sort_dir, all_projects)
        path = ''
        if filters:
            path += '?' + '&'.join(filters)

        if limit is None:
            return self._list(self._path(path),
                              "containers", qparams=kwargs)
        else:
            return self._list_pagination(self._path(path),
                                         "containers",
                                         limit=limit)

    def get(self, id, **kwargs):
        try:
            return self._list(self._path(id),
                              qparams=kwargs)[0]
        except IndexError:
            return None

    def create(self, **kwargs):
        self._process_command(kwargs)
        self._process_mounts(kwargs)
        self._process_tty(kwargs)

        new = {}
        for (key, value) in kwargs.items():
            if key in CREATION_ATTRIBUTES:
                new[key] = value
            else:
                raise exceptions.InvalidAttribute(
                    "Key must be in %s" % ','.join(CREATION_ATTRIBUTES))
        return self._create(self._path(), new)

    def _process_command(self, kwargs):
        cmd_microversion = api_versions.APIVersion("1.20")
        if self.api_version < cmd_microversion:
            command = kwargs.pop('command', None)
            if command:
                kwargs['command'] = utils.parse_command(command)

    def _process_mounts(self, kwargs):
        mounts = kwargs.get('mounts', None)
        if mounts:
            for mount in mounts:
                if mount.get('type') == 'bind':
                    mount['source'] = utils.encode_file_data(mount['source'])

    def _process_tty(self, kwargs):
        tty_microversion = api_versions.APIVersion("1.36")
        if self.api_version >= tty_microversion:
            if 'interactive' in kwargs and 'tty' not in kwargs:
                kwargs['tty'] = kwargs['interactive']

    def delete(self, id, **kwargs):
        return self._delete(self._path(id),
                            qparams=kwargs)

    def _action(self, id, action, method='POST', qparams=None, **kwargs):
        if qparams:
            action = "%s?%s" % (action,
                                parse.urlencode(qparams))
        kwargs.setdefault('headers', {})
        kwargs['headers'].setdefault('Content-Length', '0')
        resp, body = self.api.json_request(method,
                                           self._path(id) + action,
                                           **kwargs)
        return resp, body

    def start(self, id):
        return self._action(id, '/start')

    def stop(self, id, timeout):
        return self._action(id, '/stop',
                            qparams={'timeout': timeout})

    def rebuild(self, id, **kwargs):
        return self._action(id, '/rebuild',
                            qparams=kwargs)

    def restart(self, id, timeout):
        return self._action(id, '/reboot',
                            qparams={'timeout': timeout})

    def pause(self, id):
        return self._action(id, '/pause')

    def unpause(self, id):
        return self._action(id, '/unpause')

    def logs(self, id, **kwargs):
        if kwargs['stdout'] is False and kwargs['stderr'] is False:
            kwargs['stdout'] = True
            kwargs['stderr'] = True
        return self._action(id, '/logs', method='GET',
                            qparams=kwargs)[1]

    def execute(self, id, **kwargs):
        self._process_execute_tty(kwargs)
        return self._action(id, '/execute',
                            qparams=kwargs)[1]

    def execute_run(self, id: str, args: str | Sequence[str],
                    check: bool = False, *, stdin: BinaryIO | None = None,
                    stdout: BinaryIO | None = None,
                    stderr: BinaryIO | None = None) -> CommandResult:
        """Run a command and wait for it to exit.

        By default, the client captures stdout and stderr separately as
        bytes. Pass a binary file for either output to write it as it
        arrives. The client leaves your files open.

        :param id: Container name or ID.
        :param args: Arguments or a command line. To use a shell, invoke
            it explicitly, as in ``['sh', '-c', 'ls | wc -l']``.
        :param check: Require a zero exit code.
        :param stdin: Buffered binary file to read with ``read1(n)`` until EOF.
        :param stdout: Binary file for standard output.
        :param stderr: Binary file for standard error.
        :returns: A :class:`CommandResult` with the exit code and captured
            output. Each redirected output is ``None``.
        :raises zunclient.exceptions.UnsupportedVersion: If you pass stdin
            with Zun API versions earlier than 1.42.
        :raises zunclient.exceptions.CommandFailed: If ``check=True`` and
            the command exits with a nonzero code. The exception includes
            captured output and has ``None`` for each redirected output.
        :raises zunclient.exceptions.SessionError: If the session ends
            without an exit code, including when the program doesn't exist.
        """
        def _capture_buffer(stream: BinaryIO | None) -> io.BytesIO | None:
            # If a stream is None, capture the output in a buffer
            return io.BytesIO() if stream is None else None

        def _captured_bytes(buffer: io.BytesIO | None) -> bytes | None:
            # Return None if the output went directly to the caller's stream.
            return buffer.getvalue() if buffer is not None else None

        stdout_buffer = _capture_buffer(stdout)
        stderr_buffer = _capture_buffer(stderr)
        code = self.execute_stream(
            id, args, stdin=stdin,
            stdout=stdout_buffer or stdout,
            stderr=stderr_buffer or stderr)

        result = CommandResult(id, args, code,
                               _captured_bytes(stdout_buffer),
                               _captured_bytes(stderr_buffer))
        if check:
            result.check_returncode()
        return result

    def execute_stream(self, id, args, *, stdin=None, stdout=None, stderr=None,
                       tty: bool = False,
                       sizes: queue.SimpleQueue[tuple[int, int]] | None = None,
                       cancel: threading.Event | None = None) -> int:
        """Run a command with binary input and output streams.

        The command can write output while it reads stdin. At the end
        of the input, the client closes the stdin channel and keeps
        reading its output and exit code. Your streams stay open.

        Pass open binary files for stdout, stderr or both. The client
        discards any output you omit. It flushes each write before
        reading more output or the exit code.

        :param id: Container name or ID.
        :param args: Arguments or command string, as in :meth:`execute_run`.
        :param stdin: Buffered binary stream with a ``read1(n)`` method.
            An empty byte string signals EOF. A blocked read can keep
            this call waiting after the command exits. A live source
            should return ``None`` periodically while idle so the client
            can send resizes and notice when the command exits.
        :param stdout: File for standard output.
        :param stderr: File for standard error.
        :param tty: Request a terminal. Kubernetes sends both output
            streams to ``stdout`` in this mode.
        :param sizes: With ``tty=True``, a queue of ``(columns, rows)`` pairs.
            Put the initial size in the queue before calling this method
            and add a pair each time the terminal changes size.
        :param cancel: To stop waiting for the command, set this event
            from another thread. The command may keep running in the
            container. Cancellation cannot interrupt a connection attempt
            or a read or write on a local stream.
        :returns: The command's exit code.
        :raises concurrent.futures.CancelledError: If cancellation takes
            effect before the client receives an exit code.
        :raises zunclient.exceptions.SessionError: If the session ends
            without an exit code for any other reason.
        :raises zunclient.exceptions.UnsupportedVersion: If you request
            stdin and a terminal independently before API 1.42.
        :raises OSError: If a file accepts only part of a write.
        """
        session = self._exec_session(id, args, has_stdin=stdin is not None,
                                     tty=tty, cancel=cancel)
        try:
            return session.stream(stdin=stdin, stdout=stdout, stderr=stderr,
                                  sizes=sizes, cancel=cancel)
        finally:
            session.close()

    def copy_from(self, id, src_path, dest_dir):
        """Copy a file or directory from the container into dest_dir.

        Extract files as tar sends them. If the copy fails, files in
        dest_dir may already have been overwritten or partially written.

        Extraction uses Python's ``tarfile.data_filter`` policy, except that
        symbolic links may point outside dest_dir.

        :returns: ``None`` after extraction and a zero exit code from tar.
        :raises CommandFailed: if tar exits with a nonzero status.
            For example, tar may skip an unreadable file while successfully
            archiving the rest of a directory.
        :raises tarfile.FilterError: if extraction would write outside
            dest_dir or create a special file such as a device or FIFO.
        :raises tarfile.ReadError: if tarfile cannot read the archive,
            for example if it ends in the middle of a file.
        :raises zunclient.exceptions.SessionError: if the session ends
            without an exit code.
        :raises OSError: if the client cannot write to dest_dir.
        """
        file_transfer.download(self.execute_stream, id, src_path, dest_dir)

    def copy_to(self, id, src_path, dest_dir):
        """Copy a local file or directory into dest_dir in the container.

        The container must have tar installed and dest_dir must already
        exist. If the copy fails, files in dest_dir may already have been
        overwritten or partially written.

        :returns: ``None`` after the client reads the source and tar exits
            successfully in the container.
        :raises zunclient.exceptions.UnsupportedVersion: if the selected
            API version is earlier than 1.42.
        :raises OSError: if the client cannot read the source.
        :raises CommandFailed: if tar exits with a nonzero status and
            the client had no local read error.
        :raises zunclient.exceptions.SessionError: if the session ends
            without an exit code.
        """
        # Check before the upload worker starts reading local files.
        self._check_independent_tty()
        file_transfer.upload(self.execute_stream, id, src_path, dest_dir)

    def _check_independent_tty(self) -> None:
        if self.api_version < api_versions.APIVersion('1.42'):
            raise exceptions.UnsupportedVersion(
                "Requesting stdin or a terminal alone requires API 1.42")

    def _exec_session(
            self, id, args, *, has_stdin: bool = False, tty: bool = False,
            cancel: threading.Event | None = None) -> k8s_exec.ExecSession:
        """Open the command's WebSocket at the URL returned by Zun."""
        if cancel is not None and cancel.is_set():
            raise futures.CancelledError()
        options = {}
        if has_stdin:
            options['interactive'] = True
        # By default, interactive=True also requests a terminal.
        # API 1.42 lets us request either one on its own.
        if has_stdin != tty:
            self._check_independent_tty()
            options['tty'] = tty

        command = args
        if not isinstance(command, str):
            # The server splits the command with shlex.split, which undoes
            # shlex.join exactly.
            command = shlex.join(command)
        # Instead of running when the REST API returns, the command begins
        # execution when the websocket connects.
        response = self.execute(id, command=command, run=False, **options)
        # Don't start the command if the caller cancelled while Zun
        # was preparing the URL.
        if cancel is not None and cancel.is_set():
            raise futures.CancelledError()
        return k8s_exec.connect(response['proxy_url'])

    def _process_execute_tty(self, kwargs):
        tty_microversion = api_versions.APIVersion("1.42")
        if self.api_version >= tty_microversion:
            if 'interactive' in kwargs and 'tty' not in kwargs:
                kwargs['tty'] = kwargs['interactive']

    def execute_resize(self, id, exec_id, width, height):
        self._action(id, '/execute_resize',
                     qparams={'exec_id': exec_id, 'w': width, 'h': height})[1]

    def kill(self, id, signal=None):
        return self._action(id, '/kill',
                            qparams={'signal': signal})[1]

    def run(self, **kwargs):
        self._process_command(kwargs)
        self._process_mounts(kwargs)
        self._process_tty(kwargs)

        if not set(kwargs).issubset(CREATION_ATTRIBUTES):
            raise exceptions.InvalidAttribute(
                "Key must be in %s" % ','.join(CREATION_ATTRIBUTES))
        else:
            return self._create(self._path() + '?run=true', kwargs)

    def rename(self, id, name):
        return self._action(id, '/rename',
                            qparams={'name': name})

    def update(self, id, **patch):
        return self._update(self._path(id), patch)

    def attach(self, id):
        return self._action(id, '/attach', method='GET')[1]

    def resize(self, id, width, height):
        return self._action(id, '/resize',
                            qparams={'w': width, 'h': height})[1]

    def top(self, id, ps_args=None):
        return self._action(id, '/top', method='GET',
                            qparams={'ps_args': ps_args})[1]

    def get_archive(self, id, path):
        res = self._action(id, '/get_archive', method='GET',
                           qparams={'path': path})[1]
        # API version 1.25 or later will return Base64-encoded data
        if self.api_version >= api_versions.APIVersion("1.25"):
            res['data'] = utils.decode_file_data(res['data'])
        else:
            res['data'] = res['data'].encode()
        return res

    def put_archive(self, id, path, data):
        # API version 1.25 or later will expect Base64-encoded data
        if self.api_version >= api_versions.APIVersion("1.25"):
            data = utils.encode_file_data(data)
        return self._action(id, '/put_archive',
                            qparams={'path': path},
                            body={'data': data})

    def stats(self, id):
        return self._action(id, '/stats', method='GET')[1]

    def commit(self, id, repository, tag=None):
        if tag is not None:
            return self._action(id, '/commit', qparams={
                                'repository': repository, 'tag': tag})[1]
        else:
            return self._action(id, '/commit', qparams={
                                'repository': repository})[1]

    def add_security_group(self, id, security_group):
        return self._action(id, '/add_security_group',
                            qparams={'name': security_group})

    def network_detach(self, container, **kwargs):
        return self._action(container, '/network_detach',
                            qparams=kwargs)

    def network_attach(self, container, **kwargs):
        return self._action(container, '/network_attach',
                            qparams=kwargs)

    def network_list(self, container):
        return self._list(self._path(container) + '/network_list',
                          "networks")

    def remove_security_group(self, id, security_group):
        return self._action(id, '/remove_security_group',
                            qparams={'name': security_group})
