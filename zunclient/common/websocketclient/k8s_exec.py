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

"""Run a command over a Kubernetes exec session and exchange its I/O."""

import json

from oslo_log import log as logging
import websocket

from zunclient.common.websocketclient import exceptions

LOG = logging.getLogger(__name__)

V5_PROTOCOL = 'v5.channel.k8s.io'

# The first byte of each message says which channel it is on. ERROR carries
# the command's result as a Kubernetes Status in JSON, sent for success too.
# A CLOSE message's payload is the channel being closed; the client sends it
# for STDIN to signal end of input.
STDIN = 0
STDOUT = 1
STDERR = 2
ERROR = 3
RESIZE = 4
CLOSE = 255

# How long to wait for the websocket to connect. Reads and writes after that
# have no timeout, so an idle interactive session stays open.
_CONNECT_TIMEOUT = 30


class SessionError(exceptions.ContainerWebSocketException):
    """The session ended without the command's exit code.

    :ivar status: the Kubernetes Status, as a dict, if one arrived.
    :ivar reason: how the connection ended, as text.
    """

    def __init__(self, status=None, reason=None):
        self.status = status
        self.reason = reason
        if status:
            message = ("Kubernetes couldn't run the command: %s"
                       % status.get('message'))
        else:
            message = ("The exec session ended without the command's "
                       "exit code (%s)" % reason)
        super(SessionError, self).__init__(message=message)


def connect(url):
    """Start an exec session at the URL that containers.execute returned."""
    ws = websocket.create_connection(
        url, subprotocols=[V5_PROTOCOL], timeout=_CONNECT_TIMEOUT)
    ws.settimeout(None)
    return ExecSession(ws)


class ExecSession(object):
    """A command running in a container, over a websocket.

    The session is driven by its caller and starts no threads. It is not
    thread-safe: use it from one thread only.

    Output is pulled. For an event loop or ``select``, wait until
    ``fileno()`` is readable, then handle every item ``read_ready()``
    returns. To run a command to the end, use ``read_all()`` or ``wait()``.

    ``send_input()`` does not read output. A caller that writes a lot of
    input to a command that also writes a lot of output must keep reading
    output in between, or both sides can wait on each other forever.
    """

    def __init__(self, ws):
        self._ws = ws
        self._status = None
        self._ended = None
        self._stdin_closed = False
        self.closed = False
        self.exit_code = None

    def fileno(self):
        """The socket's file descriptor, for an event loop or ``select``."""
        return self._ws.fileno()

    def has_pending_data(self):
        """Whether TLS holds received data that ``select`` can't see."""
        pending = getattr(getattr(self._ws, 'sock', None), 'pending', None)
        if callable(pending):
            count = pending()
            return isinstance(count, int) and count > 0
        return False

    def read_ready(self):
        """Read the output that has arrived, without waiting for more.

        Call when ``fileno()`` is readable. Reads one message from the
        socket, plus any more that TLS already holds.

        :returns: a list of ``(channel, data)``, where channel is STDOUT or
            STDERR. It can be empty, for example after a ping.
        """
        items = []
        while not self.closed:
            item = self._recv_one()
            if item is not None:
                items.append(item)
            if not self.has_pending_data():
                break
        return items

    def send_input(self, data):
        """Send bytes to the command's stdin.

        Blocks while the server isn't accepting input. Doesn't read output.

        :raises ValueError: if stdin was already closed.
        :raises BrokenPipeError: if the session has ended.
        """
        if self._stdin_closed:
            raise ValueError("stdin is closed")
        if not data:
            return
        self._send(bytes((STDIN,)) + bytes(data))

    def close_stdin(self):
        """Signal end of input to the command. Repeat calls do nothing."""
        if self._stdin_closed:
            return
        self._stdin_closed = True
        try:
            self._send(bytes((CLOSE, STDIN)))
        except BrokenPipeError:
            pass

    def resize(self, width, height):
        """Set the size of the command's terminal, in characters.

        :raises BrokenPipeError: if the session has ended.
        """
        size = json.dumps({'Width': int(width), 'Height': int(height)})
        self._send(bytes((RESIZE,)) + size.encode('ascii'))

    def wait(self):
        """Read to the end, discarding output; return the exit code.

        :raises SessionError: if the connection ended before the exit code
            arrived.
        """
        while self._recv() is not None:
            pass
        return self._result()

    def read_all(self):
        """Read to the end; return (stdout, stderr) and set exit_code.

        :raises SessionError: if the connection ended before the exit code
            arrived.
        """
        out, err = [], []
        while True:
            item = self._recv()
            if item is None:
                break
            channel, data = item
            (out if channel == STDOUT else err).append(data)
        self._result()
        return b''.join(out), b''.join(err)

    def close(self):
        """Close the session's websocket and release its socket."""
        if not self.closed:
            self._end("closed by the caller")
        try:
            self._ws.close()
        except (OSError, websocket.WebSocketException):
            pass
        # After the server closes the session, websocket-client's close()
        # returns early and leaves the socket open; shutdown() releases it.
        try:
            self._ws.shutdown()
        except (OSError, websocket.WebSocketException):
            pass

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        self.close()

    def _send(self, message):
        try:
            self._ws.send(message, websocket.ABNF.OPCODE_BINARY)
        except (OSError, websocket.WebSocketException) as e:
            raise BrokenPipeError("the exec session has ended") from e

    def _recv(self):
        """Wait for the next ``(channel, data)``, or None at the end."""
        while not self.closed:
            item = self._recv_one()
            if item is not None:
                return item
        return None

    def _recv_one(self):
        """Read one message; return ``(channel, data)`` if it was output.

        Pings and the exit status return None, so that ``read_ready`` never
        waits for output after the socket became readable for one of them.
        """
        try:
            opcode, data = self._ws.recv_data(control_frame=True)
        except (OSError, websocket.WebSocketException) as e:
            # The connection was lost. If the exit code had already
            # arrived, it is still the answer.
            self._end(repr(e))
            return None
        if opcode == websocket.ABNF.OPCODE_CLOSE:
            self._end(_close_reason(data))
            return None
        if opcode != websocket.ABNF.OPCODE_BINARY or not data:
            return None
        channel, payload = data[0], data[1:]
        if channel in (STDOUT, STDERR):
            return (channel, payload) if payload else None
        if channel == ERROR:
            self._status = _parse_status(payload)
        return None

    def _end(self, reason):
        self.closed = True
        self._ended = reason
        self.exit_code = _exit_code(self._status)

    def _result(self):
        if self.exit_code is None:
            raise SessionError(self._status, self._ended)
        return self.exit_code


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
