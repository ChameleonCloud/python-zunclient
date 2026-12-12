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

"""The remotecommand v5 protocol, without I/O.

A message is the payload of one complete binary websocket message: a channel
byte, then data. Session turns the caller's actions into messages to send,
and received messages into events. The rules follow client-go's
tools/remotecommand.
"""

import dataclasses
import json
import re

from zunclient.remotecommand import errors

SUBPROTOCOL = 'v5.channel.k8s.io'

STDIN = 0
STDOUT = 1
STDERR = 2
ERROR = 3
RESIZE = 4
CLOSE = 255

NORMAL_CLOSURE = 1000


@dataclasses.dataclass(frozen=True)
class Stdout(object):
    data: bytes


@dataclasses.dataclass(frozen=True)
class Stderr(object):
    data: bytes


@dataclasses.dataclass(frozen=True)
class Exited(object):
    """The command exited with this code (0 to 255)."""

    code: int


@dataclasses.dataclass(frozen=True)
class RemoteError(object):
    """The server reported a failure other than an exit code.

    For example, the executable wasn't found. The command may not have run.
    """

    reason: str
    message: str


@dataclasses.dataclass(frozen=True)
class Lost(object):
    """The connection closed without a Status; the outcome is unknown."""

    code: int
    reason: str


class Session(object):
    """One remote command's protocol state.

    :param stdin: whether the session was started with stdin attached.
    :param tty: whether the session was started with a TTY.
    """

    def __init__(self, *, stdin, tty):
        self.stdin = stdin
        self.tty = tty
        self._stdin_closed = False
        self._status = bytearray()
        self._ended = False

    def write_stdin(self, data):
        """Return the message that sends data to the command's stdin."""
        self._check_stdin_open()
        return bytes([STDIN]) + data

    def close_stdin(self):
        """Return the message that closes the command's stdin."""
        self._check_stdin_open()
        self._stdin_closed = True
        return bytes([CLOSE, STDIN])

    def resize(self, columns, lines):
        """Return the message that sets the terminal's size."""
        if not self.tty:
            raise ValueError("the session has no TTY")
        for value in (columns, lines):
            if not isinstance(value, int) or not 0 <= value <= 0xFFFF:
                raise ValueError("terminal size out of range: %r" % value)
        # The same bytes as client-go's json.Encoder, newline included.
        size = json.dumps({'Width': columns, 'Height': lines},
                          separators=(',', ':'))
        return bytes([RESIZE]) + size.encode() + b'\n'

    def receive(self, message):
        """Interpret a received message; return an event or None.

        :raises ProtocolError: for an empty message.
        """
        if not message:
            raise errors.ProtocolError("empty message")
        channel, data = message[0], message[1:]
        if not data:
            return None
        if channel == STDOUT:
            return Stdout(data)
        # With a TTY, stderr is merged into stdout, and client-go discards
        # channel 2 like any channel it didn't open.
        if channel == STDERR and not self.tty:
            return Stderr(data)
        if channel == ERROR:
            # client-go reads this channel until the connection closes, so a
            # Status may span several messages.
            self._status += data
        return None

    def connection_closed(self, code, reason):
        """Return the session's outcome, now that the connection is closed.

        :param code: the websocket close code; 1006 if the connection closed
            without a close message.
        :param reason: the close reason, as text.
        :returns: Exited, RemoteError or Lost; None if already returned.
        :raises ProtocolError: if the server closed normally after sending
            something other than a valid Status.
        """
        if self._ended:
            return None
        self._ended = True
        if not self._status:
            return Lost(code, reason)
        try:
            return _decode_status(bytes(self._status))
        except errors.ProtocolError:
            if code == NORMAL_CLOSURE:
                raise
            # The connection broke partway through the Status.
            return Lost(code, reason)

    def _check_stdin_open(self):
        if not self.stdin:
            raise ValueError("the session has no stdin")
        if self._stdin_closed:
            raise ValueError("stdin is closed")


def _decode_status(raw):
    """Decode a metav1.Status as client-go's errorDecoderV4 does."""
    try:
        status = json.loads(raw)
    except ValueError as e:
        raise errors.ProtocolError("unreadable Status: %s" % e)
    if not isinstance(status, dict):
        raise errors.ProtocolError("Status is not a JSON object")
    result = _string(status, 'status')
    reason = _string(status, 'reason')
    if result == 'Success':
        return Exited(0)
    if result != 'Failure':
        raise errors.ProtocolError("unknown Status %r" % result)
    if reason != 'NonZeroExitCode':
        return RemoteError(reason, _string(status, 'message'))
    details = status.get('details')
    if not isinstance(details, dict):
        raise errors.ProtocolError("NonZeroExitCode Status has no details")
    causes = details.get('causes') or []
    if not isinstance(causes, list):
        raise errors.ProtocolError("Status causes is not a list")
    for cause in causes:
        if not isinstance(cause, dict) or cause.get('reason') != 'ExitCode':
            continue
        # Like Go's strconv.ParseUint(s, 10, 8): ASCII digits, at most 255.
        value = cause.get('message')
        if not (isinstance(value, str) and re.fullmatch('[0-9]+', value)
                and int(value) <= 255):
            raise errors.ProtocolError("invalid exit code %r" % (value,))
        return Exited(int(value))
    raise errors.ProtocolError("NonZeroExitCode Status has no ExitCode cause")


def _string(status, key):
    value = status.get(key, '')
    if not isinstance(value, str):
        raise errors.ProtocolError("Status %s is not a string" % key)
    return value
