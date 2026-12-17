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

"""Handle exec and cp for both zun and openstack appcontainer."""

import argparse
import functools
import io
import os
import sys
import tarfile

from zunclient import api_versions
from zunclient.common import file_transfer
from zunclient.common import terminal
from zunclient.common import utils
from zunclient.common.websocketclient import websocketclient
from zunclient import exceptions
from zunclient.v1 import client
from zunclient.v1 import containers


INTERACTIVE_HELP = ('Forward stdin. Before API 1.42, this also allocates '
                    'a terminal.')
TTY_HELP = 'Allocate a terminal. Use -it for a shell (API 1.42 or later).'


def _supports_streaming(manager: containers.ContainerManager) -> bool:
    return manager.api_version >= api_versions.APIVersion('1.42')


def execute(cs: client.Client, args: argparse.Namespace) -> int | None:
    """Return the exit code, or None for interactive exec before API 1.42."""
    if _supports_streaming(cs.containers):
        return _via_execute_stream(cs.containers, args)
    return _via_execute(cs, args)


def _via_execute_stream(
    manager: containers.ContainerManager, args: argparse.Namespace
) -> int:
    if not args.tty:
        if args.interactive and sys.stdin.isatty():
            print('WARNING: Forwarding stdin without a terminal. '
                  'Use -it for an interactive shell.', file=sys.stderr)
        return manager.execute_stream(
            args.container,
            args.command,
            stdin=terminal.PollingStdin() if args.interactive else None,  # -i
            stdout=sys.stdout.buffer,
            stderr=sys.stderr.buffer,
        )

    with terminal.StreamingTerminal.open() as console:
        return manager.execute_stream(
            args.container,
            args.command,
            stdout=sys.stdout.buffer,
            stderr=sys.stderr.buffer,
            tty=True,
            stdin=console if args.interactive else None,    # -it
            sizes=console.sizes,
        )


def _via_execute(cs: client.Client, args: argparse.Namespace) -> int | None:
    if args.tty:
        raise exceptions.CommandError(
            '--tty requires API 1.42. Use --interactive for a shell.')
    opts = {}
    opts['command'] = utils.parse_command(args.command)
    if args.interactive:
        opts['interactive'] = True
        opts['run'] = False
    response = cs.containers.execute(args.container, **opts)
    if args.interactive:
        exec_id = response['exec_id']
        url = response['proxy_url']
        websocketclient.do_exec(cs, url, args.container, exec_id, "~", 0.5)
    else:
        output = response['output']
        exit_code = response['exit_code']
        print(output)
        return exit_code


def copy(manager: containers.ContainerManager, source: str, destination: str,
         usage: str) -> int:
    """Copy a file or directory and return the status for the shell."""
    if _supports_streaming(manager):
        execute = functools.partial(manager.execute_stream,
                                    stderr=sys.stderr.buffer)
        copy_from = functools.partial(file_transfer.download, execute)
        copy_to = functools.partial(file_transfer.upload, execute)
    else:
        copy_from = functools.partial(_copy_from_archive, manager)
        copy_to = functools.partial(_copy_to_archive, manager)

    try:
        if ':' in source:
            container, path = source.split(':', 1)
            copy_from(container, path, destination)
        elif ':' in destination:
            container, path = destination.split(':', 1)
            copy_to(container, source, path)
        else:
            print("Please check the parameters for zun copy!")
            print("Usage:")
            print(usage + " container:src_path dest_path|-")
            print(usage + " src_path|- container:dest_path")
    except exceptions.CommandFailed as error:
        return error.returncode
    return 0


def _copy_to_archive(manager: containers.ContainerManager, container: str,
                     source: str, destination: str) -> None:
    data = io.BytesIO()
    with tarfile.open(fileobj=data, mode='w') as tar:
        tar.add(source, arcname=os.path.basename(source))
    manager.put_archive(id=container, path=destination, data=data.getvalue())


def _copy_from_archive(manager: containers.ContainerManager, container: str,
                       source: str, destination: str) -> None:
    archive = manager.get_archive(id=container, path=source)
    with tarfile.open(fileobj=io.BytesIO(archive['data'])) as tar:
        tar.extractall(  # nosec B202
            destination, filter=file_transfer.download_filter)
