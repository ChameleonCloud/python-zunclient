================================
 The :mod:`zunclient` Python API
================================

.. module:: zunclient
   :synopsis: A client for the OpenStack Zun API.

.. currentmodule:: zunclient

Usage
-----

First create a client instance with your credentials::

    >>> from zunclient import client
    >>> zun = client.Client(VERSION, auth_url=AUTH_URL, username=USERNAME,
    ...                     password=PASSWORD, project_name=PROJECT_NAME,
    ...                     user_domain_name='default',
    ...                     project_domain_name='default')

Here ``VERSION`` can be a string or ``zunclient.api_versions.APIVersion`` obj.
If you prefer string value, you can use ``1`` or
``1.X`` (where X is a microversion).

Alternatively, you can create a client instance using the keystoneauth
session API::

    >>> from keystoneauth1 import loading
    >>> from keystoneauth1 import session
    >>> from zunclient import client
    >>> loader = loading.get_plugin_loader('password')
    >>> auth = loader.load_from_options(auth_url=AUTH_URL,
    ...                                 username=USERNAME,
    ...                                 password=PASSWORD,
    ...                                 project_name=PROJECT_NAME,
    ...                                 user_domain_name='default',
    ...                                 project_domain_name='default')
    >>> sess = session.Session(auth=auth)
    >>> zun = client.Client(VERSION, session=sess)

If you have PROJECT_NAME instead of a PROJECT_ID, use the project_name
parameter. Similarly, if your cloud uses keystone v3 and you have a DOMAIN_NAME
or DOMAIN_ID, provide it as `user_domain_(name|id)` and if you are using a
PROJECT_NAME also provide the domain information as `project_domain_(name|id)`.

Then call methods on its managers::

    >>> zun.containers.list()
    [<Container {...}>]

    >>> zun.containers.run(name="my-container", image='nginx')
    <Container {...}>

Capture or redirect command output
----------------------------------

By default, ``execute_run()`` captures stdout and stderr as bytes in
``result.stdout`` and ``result.stderr``. If you pass an open binary file
for either stream, the client writes that stream directly to the file
and sets the corresponding result attribute to ``None``.

This example runs ``gzip -c`` in a running Kubernetes-backed container.
It writes the compressed log to stdout. Redirecting stdout to a local
file keeps the log out of memory and leaves any error message in
``result.stderr``::

    >>> with open("app.log.gz", "wb") as output:
    ...     result = zun.containers.execute_run(
    ...         "my-container", ["gzip", "-c", "/var/log/app.log"],
    ...         stdout=output)
    >>> if result.returncode:
    ...     print(result.stderr.decode(errors="replace"))

Pass ``check=True`` to raise ``zunclient.exceptions.CommandFailed`` on a
nonzero exit. The exception has the same ``returncode``, ``stdout`` and
``stderr`` attributes as the result.

Stream command output
---------------------

Use ``execute_stream()`` to write output to binary streams. The client
discards stdout or stderr if you omit it. This example saves a directory
listing to a file and displays errors on the terminal::

    >>> import sys
    >>> with open("listing.txt", "wb") as output:
    ...     code = zun.containers.execute_stream(
    ...         "my-container", ["ls", "-lR", "/var"],
    ...         stdout=output, stderr=sys.stderr.buffer)

The call blocks until the session ends and returns the command's exit
code. The client flushes each write as output arrives and leaves your
streams open.

If a write fails, the file may contain only part of the output. If the
connection closes without an exit code, both ``execute_run()`` and
``execute_stream()`` raise ``zunclient.exceptions.SessionError``. The command
may already have run.

To stop waiting for a command, pass a ``threading.Event`` as ``cancel``
to ``execute_stream()``. For example, a timer can call ``cancel.set()``
after 30 seconds. The command may keep running in the container.

If the client receives an exit code before cancellation takes effect,
``execute_stream()`` returns it. Otherwise the call raises
``concurrent.futures.CancelledError``.

Cancellation cannot interrupt a connection attempt or a read or write
on a local stream. The call waits for that operation to finish.

Pipe a file into a command
--------------------------

Passing ``stdin`` without a terminal to ``execute_run()`` or ``execute_stream()``
requires API 1.42 or later. On earlier versions, the client raises
``zunclient.exceptions.UnsupportedVersion`` before starting the command.

Open the input file in binary mode. This example runs ``wc -c`` in the
container to count the bytes in a local file::

    >>> import sys
    >>> with open("input.txt", "rb") as source:
    ...     code = zun.containers.execute_stream(
    ...         "my-container", ["wc", "-c"], stdin=source,
    ...         stdout=sys.stdout.buffer, stderr=sys.stderr.buffer)

When the client reaches the end of the local file, it closes the
command's stdin. ``wc`` can then print the byte count. The client
keeps reading to get the output and exit code.

Request a terminal
------------------

Use ``tty=True`` for programs that expect a terminal. A terminal combines
standard output and standard error. Pass ``stdout`` to see both.

For example, ``ls`` can display file names in columns when it writes to
a terminal. Requesting a terminal without passing ``stdin``
requires Zun API 1.42 or later::

    >>> import sys
    >>> code = zun.containers.execute_stream(
    ...     "my-container", ["ls", "/usr/bin"], tty=True,
    ...     stdout=sys.stdout.buffer)

For an interactive shell, also pass a keyboard reader as ``stdin``.
To keep the shell's display in sync with your window, pass a
``queue.SimpleQueue`` as ``sizes``. Put the initial ``(columns, rows)``
pair in the queue before calling ``execute_stream()``. Add a new pair
whenever the window changes size.

The client checks for new sizes between reads from ``stdin``. Have
``read1(n)`` return ``None`` periodically while the keyboard is idle so
the window can resize without a keystroke. Returning ``b''`` closes
the stdin channel.

Download files from a container
-------------------------------

Use ``copy_from()`` to download a file or directory from a running
container that has ``tar`` installed. This example copies ``/srv/data``
into the current directory as ``./data``::

    >>> zun.containers.copy_from("my-container", "/srv/data", ".")

The client extracts files as they arrive. A failed download can leave
files overwritten or incomplete. If ``tar`` exits with a nonzero code,
``copy_from()`` raises ``CommandFailed`` with that exit code and empty
``stdout`` and ``stderr``.

If an archive is cut short between files or a later header is damaged,
``tarfile`` can stop without reporting that files are missing.

Upload files to a container
---------------------------

Use ``copy_to()`` to upload a local file or directory to a running container.
Uploads require Zun API 1.42 or later and ``tar`` in the container.
This example copies the local directory ``inputs`` into the existing
directory ``/srv``, creating ``/srv/inputs``::

    >>> zun.containers.copy_to("my-container", "inputs", "/srv")

The client streams a tar archive to the container, so the whole archive
doesn't need to fit in memory. A failed upload can leave files overwritten
or incomplete in the container.
