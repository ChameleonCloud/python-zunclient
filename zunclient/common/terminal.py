# Copyright 2010 Jacob Kaplan-Moss
# Copyright 2011 OpenStack Foundation
# Copyright 2012 Grid Dynamics
# Copyright 2013 OpenStack Foundation
# All Rights Reserved.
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

"""Manage the local terminal for interactive container sessions."""

from collections.abc import Generator
import contextlib
import os
import queue
import select
import signal
import sys
import termios
import tty
from typing import TextIO

from oslo_log import log as logging

LOG = logging.getLogger(__name__)


class Terminal:
    """Manage local terminal settings and read the window size."""

    def __init__(self) -> None:
        self.old_settings = None

    def setup_tty(self, *, when: int = termios.TCSAFLUSH) -> None:
        """Enter raw mode once, preserving the original terminal settings."""
        if self.old_settings is not None:
            return
        if os.isatty(sys.stdin.fileno()):
            LOG.debug('putting tty into raw mode')
            self.old_settings = termios.tcgetattr(sys.stdin)
            tty.setraw(sys.stdin, when)

    def restore_tty(self) -> None:
        """Restore the terminal if setup saved its settings."""
        if self.old_settings is None:
            return
        if os.isatty(sys.stdin.fileno()):
            LOG.debug('restoring tty configuration')
            termios.tcsetattr(sys.stdin, termios.TCSADRAIN,
                              self.old_settings)
            self.old_settings = None

    def tty_size(self, fd: TextIO) -> tuple[int, int] | None:
        """Return (rows, columns) for the terminal, or None if unavailable."""
        if not os.isatty(fd.fileno()):
            return None

        try:
            size = os.get_terminal_size(fd.fileno())
        except OSError:
            try:
                return int(os.environ['LINES']), int(os.environ['COLUMNS'])
            except (KeyError, ValueError):
                return None

        return size.lines, size.columns


class WINCHHandler(object):
    """WINCH Signal handler

    WINCH Signal handler to keep the PTY correctly sized.
    """

    def __init__(self, client):
        """Initialize a new WINCH handler for the given PTY.

        Initializing a handler has no immediate side-effects. The `start()`
        method must be invoked for the signals to be trapped.
        """

        self.client = client
        self.original_handler = None

    def __enter__(self):
        """Enter

        Invoked on entering a `with` block.
        """

        self.start()
        return self

    def __exit__(self, *_):
        """Exit

        Invoked on exiting a `with` block.
        """

        self.stop()

    def start(self):
        """Start

        Start trapping WINCH signals and resizing the PTY.
        This method saves the previous WINCH handler so it can be restored on
        `stop()`.
        """

        def handle(signum, frame):
            if signum == signal.SIGWINCH:
                LOG.debug("Send command to resize the tty session")
                self.client.handle_resize()

        self.original_handler = signal.signal(signal.SIGWINCH, handle)

    def stop(self):
        """stop

        Stop trapping WINCH signals and restore the previous WINCH handler.
        """

        if self.original_handler is not None:
            signal.signal(signal.SIGWINCH, self.original_handler)


class PollingStdin:
    """Let the sender notice command exit even when stdin is idle."""

    def read1(self, size: int) -> bytes | None:
        """Return None while idle and empty bytes at EOF."""
        ready, _, _ = select.select([sys.stdin], [], [], 0.1)
        if not ready:
            return None
        return os.read(sys.stdin.fileno(), size)


class StreamingTerminal(PollingStdin):
    """Provide keyboard input and window sizes for one execute_stream call.

    Start watching for resizes on entry. Wait for the first read before
    switching to raw mode so Ctrl-C can interrupt connection setup.
    """

    def __init__(self) -> None:
        self.terminal = Terminal()
        self.sizes = queue.SimpleQueue()

    @classmethod
    @contextlib.contextmanager
    def open(cls) -> Generator['StreamingTerminal']:
        console = cls()
        with WINCHHandler(console):
            console.handle_resize()
            try:
                yield console
            finally:
                console.terminal.restore_tty()

    def handle_resize(self) -> None:
        size = self.terminal.tty_size(sys.stdout)
        if size is None:
            size = self.terminal.tty_size(sys.stdin)
        if size is not None:
            rows, columns = size
            self.sizes.put((int(columns), int(rows)))

    def read1(self, size: int) -> bytes | None:
        """Enter raw mode on the first read. Return None while idle."""
        # Keep keystrokes typed while the connection was opening.
        self.terminal.setup_tty(when=termios.TCSANOW)
        return super().read1(size)
