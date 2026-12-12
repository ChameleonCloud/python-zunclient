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


class ExecError(Exception):
    """Base class for errors from a remote command session."""


class RemoteError(ExecError):
    """The server reported a failure instead of an exit code.

    For example, the executable wasn't found. The command may not have run.

    :ivar reason: the Status reason, such as ``InternalError``.
    :ivar message: the Status message.
    """

    def __init__(self, reason, message):
        super().__init__(message)
        self.reason = reason
        self.message = message


class ConnectionLost(ExecError):
    """The connection closed before the command's outcome arrived.

    The command may still be running.

    :ivar code: the websocket close code; 1006 if there was no close message.
    :ivar reason: the close reason.
    """

    def __init__(self, code, reason):
        super().__init__("connection closed before the command's outcome "
                         "arrived (code %s%s)"
                         % (code, ': ' + reason if reason else ''))
        self.code = code
        self.reason = reason


class ProtocolError(ExecError):
    """The server broke the remotecommand protocol.

    The session can't be used after this, and the command's outcome is
    unknown.
    """
