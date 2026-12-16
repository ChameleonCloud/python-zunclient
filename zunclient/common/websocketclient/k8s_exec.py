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

"""Read a command's output and exit code from a Kubernetes exec session."""

import io
import json

from oslo_log import log as logging
import websocket

from zunclient import exceptions

LOG = logging.getLogger(__name__)

V5_PROTOCOL = 'v5.channel.k8s.io'

# The first byte of each message says which channel it is on. ERROR carries
# the command's result as a Kubernetes Status in JSON, sent for success too.
STDOUT = 1
STDERR = 2
ERROR = 3


def connect(url):
    """Start an exec session at the URL that containers.execute returned."""
    ws = websocket.create_connection(url, subprotocols=[V5_PROTOCOL])
    return ExecSession(ws)


class ExecSession(object):
    """A command running in a container, read over a websocket."""

    def __init__(self, ws):
        self._ws = ws
        self.exit_code = None

    def read_all(self):
        """Read to the end; return (stdout, stderr) and set exit_code.

        :raises exceptions.SessionError: If the session ends without an
            exit code.
        """
        out, err = io.BytesIO(), io.BytesIO()
        self.stream(stdout=out, stderr=err)
        return out.getvalue(), err.getvalue()

    def stream(self, *, stdout=None, stderr=None):
        """Write stdout and stderr as they arrive, then return the exit code.

        Discard stdout or stderr if the caller didn't supply a file for it.
        """
        outputs = {STDOUT: stdout, STDERR: stderr}
        status_bytes = bytearray()
        while True:
            try:
                opcode, data = self._ws.recv_data()
            except (OSError, websocket.WebSocketException) as e:
                # The connection was lost. If the exit code had already
                # arrived, it is still the answer.
                ended = repr(e)
                break
            if opcode == websocket.ABNF.OPCODE_CLOSE:
                ended = _close_reason(data)
                break
            if not data:
                continue
            channel, payload = data[0], data[1:]
            if channel == ERROR:
                # A single JSON status can span several messages.
                status_bytes.extend(payload)
                continue
            output = outputs.get(channel)
            if output is not None and payload:
                if output.write(payload) != len(payload):
                    raise OSError("Incomplete write to local output")
                output.flush()

        status = _parse_status(status_bytes) if status_bytes else None
        self.exit_code = _exit_code(status)
        if self.exit_code is None:
            raise exceptions.SessionError(status, ended)
        return self.exit_code

    def close(self):
        """Close the session's websocket."""
        try:
            self._ws.close()
        except (OSError, websocket.WebSocketException):
            pass
        finally:
            # If the server closes the WebSocket first, close() can
            # leave the local socket open.
            self._ws.shutdown()


def _close_reason(data):
    """The close code and reason in a close message, as text."""
    if len(data) < 2:
        return "closed with no close code"
    reason = "closed with code %d" % int.from_bytes(data[:2], 'big')
    if data[2:]:
        reason += ": " + data[2:].decode('utf-8', 'replace')
    return reason


def _parse_status(payload):
    try:
        status = json.loads(payload)
    except ValueError:
        status = None
    if not isinstance(status, dict):
        LOG.warning("Ignoring an unreadable Kubernetes Status: %r", payload)
        return None
    return status


def _exit_code(status):
    """The exit code in a Kubernetes Status, or None if it has none."""
    if not status:
        return None
    if status.get('status') == 'Success':
        return 0
    causes = (status.get('details') or {}).get('causes') or []
    for cause in causes:
        if cause.get('reason') == 'ExitCode':
            try:
                return int(cause.get('message'))
            except (TypeError, ValueError):
                LOG.warning("Ignoring an unreadable exit code: %r",
                            cause.get('message'))
                return None
    return None
