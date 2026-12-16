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

"""Exchange command input and output over a Kubernetes exec session."""

from collections.abc import Iterator
from concurrent import futures
import contextlib
import errno
import json
import queue
import socket
import threading

from oslo_log import log as logging
import websocket

from zunclient import exceptions

LOG = logging.getLogger(__name__)

V5_PROTOCOL = 'v5.channel.k8s.io'

# The first byte of each message says which channel it is on. ERROR carries
# the command's result as a Kubernetes Status in JSON, sent for success too.
# In v5, CLOSE is followed by the number of the channel to close.
STDIN = 0
STDOUT = 1
STDERR = 2
ERROR = 3
RESIZE = 4
CLOSE = 255


def connect(url):
    """Start an exec session at the URL that containers.execute returned."""
    ws = websocket.create_connection(url, subprotocols=[V5_PROTOCOL],
                                     enable_multithread=True)
    return ExecSession(ws)


class ExecSession(object):
    """A command running in a container, read over a websocket."""

    def __init__(self, ws):
        self._ws = ws

    def stream(self, *, stdin=None, stdout=None, stderr=None,
               sizes: queue.SimpleQueue[tuple[int, int]] | None = None,
               cancel: threading.Event | None = None) -> int:
        """Send input and read output until the command exits."""
        if cancel is None:
            return self._stream(stdin, stdout, stderr, sizes)
        if cancel.is_set():
            raise futures.CancelledError()

        done = threading.Event()

        def watch_cancellation() -> None:
            # Neither the sender nor the receiver can check the event
            # while blocked on the socket.
            while not done.wait(0.05):
                if cancel.is_set():
                    self._interrupt()
                    return

        watcher = threading.Thread(target=watch_cancellation)
        watcher.start()
        try:
            return self._stream(stdin, stdout, stderr, sizes)
        except exceptions.SessionError:
            if cancel.is_set():
                raise futures.CancelledError() from None
            raise
        finally:
            done.set()
            watcher.join()

    def _interrupt(self) -> None:
        # websocket-client's abort() does nothing once the peer sends
        # CLOSE, even if the reply is blocked behind a write to stdin.
        sock = self._ws.sock
        if sock is not None:
            with contextlib.suppress(OSError):
                sock.shutdown(socket.SHUT_RDWR)

    def _stream(self, stdin, stdout, stderr,
                sizes: queue.SimpleQueue[tuple[int, int]] | None) -> int:
        # The client reads local input and sends it to the command's
        # stdin in the container. If the same thread is used to both send and
        # receive, this send could block the thread and prevent reading the
        # remote command's output. Since output would not be drained, the
        # remote command may then block writing its output, stop reading
        # its input, and result in a deadlock.
        #
        # To avoid this case, the client uses a separate thread to receive
        # data, preventing a blocked send from also blocking receive.
        if stdin is None and sizes is None:
            return self._receive_output(stdout, stderr)

        # An idle shell can leave the reader waiting indefinitely.
        # ThreadPoolExecutor joins even daemon threads at shutdown.
        # Use a plain thread so the caller's daemon flag determines
        # whether Python waits for the reader.
        receiver: futures.Future[int] = futures.Future()
        reader = threading.Thread(target=self._receive_in_thread,
                                  args=(stdout, stderr, receiver))
        reader.start()
        try:
            self._send_input(stdin, sizes, receiver)
            return receiver.result()
        finally:
            # If sending fails, unblock the reader before we wait for it.
            if not receiver.done():
                self._interrupt()
            reader.join()

    def _receive_in_thread(self, stdout, stderr,
                           receiver: futures.Future[int]) -> None:
        """Pass the exit code or exception back to the sender."""
        try:
            code = self._receive_output(stdout, stderr)
        except BaseException as error:
            receiver.set_exception(error)
        else:
            receiver.set_result(code)
        finally:
            # A sender blocked in send_binary() can't check receiver.done().
            self._interrupt()

    def _send_input(self, stdin,
                    sizes: queue.SimpleQueue[tuple[int, int]] | None,
                    receiver: futures.Future[int]) -> None:
        # Keep local reads outside the handler for socket errors.
        for message in _input_messages(stdin, sizes, receiver):
            if receiver.done():
                return
            try:
                self._ws.send_binary(message)
            except (BrokenPipeError, ConnectionResetError,
                    websocket.WebSocketConnectionClosedException):
                # The command can exit before consuming all the input.
                # Let the receiver report the exit code.
                return
            except OSError as error:
                # The receiver can close the socket during a send.
                # Keep its result, including any exit code it received.
                if error.errno != errno.EBADF:
                    raise
                return

    def _receive_output(self, stdout, stderr):
        """Write output as it arrives and return the command's exit code."""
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
        code = _exit_code(status)
        if code is None:
            raise exceptions.SessionError(status, ended)
        return code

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


def _input_messages(stdin, sizes: queue.SimpleQueue[tuple[int, int]] | None,
                    receiver: futures.Future[int]) -> Iterator[bytes]:
    """Yield pending resizes before each read from stdin."""
    while stdin is not None and not receiver.done():
        resize = _next_resize(sizes, timeout=0)
        if resize is not None:
            yield resize
            continue

        # read1() returns available bytes without waiting for a full
        # buffer. A live source can also return None while idle.
        data = stdin.read1(65536)
        if data is None:
            continue
        if not data:
            yield bytes([CLOSE, STDIN])
            break
        yield bytes([STDIN]) + data

    # A command can start without stdin or keep running after EOF.
    # Wait for resizes in short intervals so we notice when it exits.
    while sizes is not None and not receiver.done():
        resize = _next_resize(sizes, timeout=0.1)
        if resize is not None:
            yield resize


def _next_resize(sizes: queue.SimpleQueue[tuple[int, int]] | None,
                 timeout: float) -> bytes | None:
    if sizes is None:
        return None
    try:
        columns, rows = sizes.get(timeout=timeout)
    except queue.Empty:
        return None
    size = json.dumps({'Width': columns, 'Height': rows})
    return bytes([RESIZE]) + size.encode()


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
