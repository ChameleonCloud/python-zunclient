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

"""Run a command in a container over a Kubernetes exec session."""

import json
import select
import ssl

import websocket
from oslo_log import log as logging

from zunclient.common.websocketclient import exceptions

LOG = logging.getLogger(__name__)

V5_PROTOCOL = "v5.channel.k8s.io"

# The first byte of each message says which channel it is on.
# ERROR carries a Kubernetes Status JSON object with success or error results.
# Sending a channel number on CLOSE will close that channel. This is used to
# close stdin.
STDIN = 0
STDOUT = 1
STDERR = 2
ERROR = 3
RESIZE = 4
CLOSE = 255


class SessionError(exceptions.ContainerWebSocketException):
    """The session ended without the command's exit code.

    :ivar status: the Kubernetes Status dict, if one arrived.
    :ivar reason: websocket opcode close reason, as text.
    """

    def __init__(
        self,
        status: dict | None = None,
        reason: str | None = None,
    ):
        self.status = status
        self.reason = reason
        if status and status.get("message"):
            cause = status["message"]
        elif reason:
            cause = reason
        else:
            cause = "unknown reason"

        super().__init__(
            message=f"The exec session ended without an exit code: {cause}"
        )


class ExecSession:
    """Session for a command running in a remote container via websocket.

    Exposes common methods to interact with the running command.
    """

    def __init__(self, ws: websocket.WebSocket):
        # get websocket from url
        self._ws = ws
        self.exit_code = None  # exit code from remote command
        self._k8s_status = None  # Parsed k8s command status

    def fileno(self):
        return self._ws.fileno()

    def ready(self) -> bool:
        """Are there bytes ready to be read, without blocking until more arrive"""

        if self.exit_code is not None:
            # Command has exited and we already read everything.
            return False

        sock = self._ws.sock
        if sock is None:
            # WebSocket has been closed.
            return False

        if isinstance(sock, ssl.SSLSocket) and sock.pending() > 0:
            # TLS may hold decrypted bytes in memory, and these should be read
            # even if the OS kernel socket buffer is empty. (Which is what
            # select() tests for.)
            return True

        # Non-blocking check to see if OS kernel socket buffer has bytes ready
        timeout = 0  # returns immediately
        readable, _, _ = select.select([sock], [], [], timeout)
        return bool(readable)

    def _set_exit_code(self, ws_close_reason: str) -> None:
        """Called when there is no more data to read. Set exit code or raise."""
        self.exit_code = _exit_code(self._k8s_status)
        if self.exit_code is None:
            raise SessionError(self._k8s_status, ws_close_reason)

    def read(self) -> tuple[bytes, bytes] | None:
        """Returns one (channel, data) message from the websocket."""
        if self.exit_code is not None:
            return

        while True:
            try:
                opcode, msg = self._ws.recv_data()
            except (OSError, websocket.WebSocketException) as e:
                close_reason = repr(e)
                self._set_exit_code(close_reason)
                return

            if opcode == websocket.ABNF.OPCODE_CLOSE:
                code, text = _parse_close_payload(msg)
                close_reason = _close_reason(code, text)
                self._set_exit_code(close_reason)
                return

            if len(msg) < 2:
                # 0: empty frame
                # 1: only channel byte, no payload
                # 2: channel byte, 1+ bytes of payload
                continue

            channel, payload = msg[0], msg[1:]
            if channel in (STDOUT, STDERR):
                return channel, payload
            elif channel == ERROR:
                # store the status dict for later
                self._k8s_status = _parse_status(payload)
                # important to keep draining the connection, there still
                # might be in-flight messages on STDOUT or STDERR
                continue

    def read_all(self) -> tuple[bytes, bytes]:
        """Read until EOF."""
        out = []
        err = []
        while True:
            msg = self.read()
            if not msg:
                break

            channel, data = msg
            if channel == STDOUT:
                out.append(data)
            elif channel == STDERR:
                err.append(data)

        return b"".join(out), b"".join(err)

    def _send(self, channel: int, payload: bytes) -> None:
        self._ws.send_binary(bytes([channel]) + payload)

    def write(self, data: bytes) -> None:
        if data:
            self._send(STDIN, data)

    def close_stdin(self) -> None:
        self._send(CLOSE, bytes([STDIN]))

    def resize(self, width: int, height: int) -> None:
        payload = json.dumps(
            {
                "Width": width,
                "Height": height,
            }
        ).encode(encoding="utf-8")
        self._send(RESIZE, payload)

    def close(self) -> None:
        try:
            self._ws.close()
        except (OSError, websocket.WebSocketException):
            pass

    def __enter__(self):
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()


def connect(url: str) -> ExecSession:
    ws = websocket.create_connection(url, subprotocols=[V5_PROTOCOL])
    return ExecSession(ws)


# Websocket Protocol Helpers
def _parse_close_payload(data: bytes) -> tuple[int | None, str | None]:
    """Parse WebSocket OPCODE_CLOSE payload."""
    status_code = None
    status_text = None

    if len(data) < 2:
        return status_code, status_text

    # Per RFC6455 5.5.1
    status_code = int.from_bytes(bytes=data[:2], byteorder="big", signed=False)
    if data[2:]:
        status_text = data[2:].decode(encoding="utf-8", errors="replace")

    return status_code, status_text


def _close_reason(status_code: int | None, status_text: str | None) -> str:
    if status_code is None:
        return "closed with no close code"
    elif status_text is None:
        return f"closed with code {status_code}"
    else:
        return f"closed with code {status_code}: {status_text}"


# Kubernetes Protocol Helpers
def _parse_status(payload: bytes) -> dict | None:
    """Parse ERROR channel bytes into Kubernetes Status dict"""
    try:
        status = json.loads(payload)
    except ValueError:
        status = None

    if not isinstance(status, dict):
        LOG.warning("Ignoring unreadable Kubernetes Status: %r", payload)
        return None

    return status


def _exit_code(status: dict | None) -> int | None:
    """Parse Kubernetes Status dict and return exit code."""
    if not status:
        return None
    if status.get("status") == "Success":
        return 0
    causes = (status.get("details") or {}).get("causes") or []
    for cause in causes:
        if cause.get("reason") == "ExitCode":
            try:
                return int(cause.get("message"))
            except (TypeError, ValueError):
                LOG.warning(
                    "Ignoring an unreadable exit code: %r",
                    cause.get("message"),
                )
                return None
    return None
