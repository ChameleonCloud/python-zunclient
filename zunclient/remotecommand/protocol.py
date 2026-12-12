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
byte, then data. The rules follow client-go's tools/remotecommand.
"""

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

CLOSE_STDIN = bytes([CLOSE, STDIN])

NORMAL_CLOSURE = 1000


def stdin_message(data):
    """Return the message that sends data to the command's stdin."""
    return bytes([STDIN]) + data


def resize_message(columns, lines):
    """Return the message that sets the terminal's size."""
    for value in (columns, lines):
        if not isinstance(value, int) or not 0 <= value <= 0xFFFF:
            raise ValueError("terminal size out of range: %r" % (value,))
    # The same bytes as client-go's json.Encoder, newline included.
    size = json.dumps({'Width': columns, 'Height': lines},
                      separators=(',', ':'))
    return bytes([RESIZE]) + size.encode() + b'\n'


def split(message):
    """Return a received message's channel and data.

    :raises ProtocolError: for an empty message.
    """
    if not message:
        raise errors.ProtocolError("empty message")
    return message[0], message[1:]


def outcome(status, close_code, close_reason):
    """Return the command's exit code once the connection has closed.

    client-go reads the Status channel until the connection closes, so a
    Status may span several messages.

    :param status: all the data received on the Status channel.
    :param close_code: the websocket close code; 1006 if the connection
        closed without a close message.
    :param close_reason: the close reason.
    :raises RemoteError: if the Status reports a failure without an exit code.
    :raises ConnectionLost: if no complete Status arrived.
    :raises ProtocolError: if the server closed normally after sending
        something other than a valid Status.
    """
    if not status:
        raise errors.ConnectionLost(close_code, close_reason)
    try:
        return _decode_status(bytes(status))
    except errors.ProtocolError:
        if close_code == NORMAL_CLOSURE:
            raise
    # The connection broke partway through the Status.
    raise errors.ConnectionLost(close_code, close_reason)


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
        return 0
    if result != 'Failure':
        raise errors.ProtocolError("unknown Status %r" % result)
    if reason != 'NonZeroExitCode':
        raise errors.RemoteError(reason, _string(status, 'message'))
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
        return int(value)
    raise errors.ProtocolError("NonZeroExitCode Status has no ExitCode cause")


def _string(status, key):
    value = status.get(key, '')
    if not isinstance(value, str):
        raise errors.ProtocolError("Status %s is not a string" % key)
    return value
