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

import ast
import pathlib

import testtools

from zunclient import remotecommand

PACKAGE = 'zunclient.remotecommand'


class TestImports(testtools.TestCase):

    def test_imports_nothing_else_from_zunclient(self):
        root = pathlib.Path(remotecommand.__file__).parent
        found = []
        for path in sorted(root.rglob('*.py')):
            tree = ast.parse(path.read_text(), str(path))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    names = [alias.name for alias in node.names]
                elif isinstance(node, ast.ImportFrom) and node.level == 0:
                    names = [node.module]
                else:
                    continue
                for name in names:
                    if (name.split('.')[0] == 'zunclient'
                            and not (name == PACKAGE
                                     or name.startswith(PACKAGE + '.'))):
                        found.append('%s: %s' % (path.name, name))
        self.assertEqual([], found)
