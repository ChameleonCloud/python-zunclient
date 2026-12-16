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

Stream command output
---------------------

Use ``execute_stream()`` to write stdout and stderr to binary streams
without keeping the entire result in memory. This script saves a directory
listing from a running Kubernetes-backed container to a file and displays
errors on the terminal::

    >>> import sys
    >>> with open("listing.txt", "wb") as output:
    ...     code = zun.containers.execute_stream(
    ...         "my-container", ["ls", "-lR", "/var"],
    ...         stdout=output, stderr=sys.stderr.buffer)

The call blocks until the session ends and returns the command's exit
code. The client flushes each write as output arrives and leaves your
streams open. If you omit ``stdout`` or ``stderr``, the client discards
that output.

If a write fails, the file may contain only part of the output. If the
connection closes without an exit code, ``execute_stream()`` raises
``zunclient.exceptions.SessionError``. The command may already have run.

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
