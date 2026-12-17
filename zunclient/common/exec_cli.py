# Licensed under the Apache License, Version 2.0 (the "License"); you may
# not use this file except in compliance with the License. You may obtain
# a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
# WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
# License for the specific language governing permissions and limitations
# under the License.

"""Handle cp for both zun and openstack appcontainer."""

import io
import os
import tarfile

from zunclient.common import file_transfer
from zunclient.v1 import containers


def copy(manager: containers.ContainerManager, source: str, destination: str,
         usage: str) -> None:
    """Copy a file or directory using the container archive endpoints."""
    if ':' in source:
        container, path = source.split(':', 1)
        archive = manager.get_archive(id=container, path=path)
        with tarfile.open(fileobj=io.BytesIO(archive['data'])) as tar:
            tar.extractall(  # nosec B202
                destination, filter=file_transfer.download_filter)
    elif ':' in destination:
        container, path = destination.split(':', 1)
        data = io.BytesIO()
        with tarfile.open(fileobj=data, mode='w') as tar:
            tar.add(source, arcname=os.path.basename(source))
        manager.put_archive(id=container, path=path, data=data.getvalue())
    else:
        print("Please check the parameters for zun copy!")
        print("Usage:")
        print(usage + " container:src_path dest_path|-")
        print(usage + " src_path|- container:dest_path")
