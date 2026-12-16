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

from concurrent import futures
import copy
import io
import os
import queue
import shutil
import tarfile
import tempfile
import threading
from typing import BinaryIO
from unittest import mock

import testtools
from testtools import matchers
from urllib import parse
import websocket
from zunclient import api_versions
from zunclient.common import utils as zun_utils
from zunclient import exceptions
from zunclient.tests.unit import utils
from zunclient.tests.unit.utils import member
from zunclient.tests.unit.utils import tar_archive
from zunclient.v1 import containers

CONTAINER1 = {'id': '1234',
              'uuid': '36e527e4-6d03-4eda-9443-904424043741',
              'name': 'test1',
              'image_pull_policy': 'never',
              'image': 'cirros',
              'command': 'sh -c "echo hello"',
              'cpu': '1',
              'memory': '256',
              'environment': {'hostname': 'zunsystem'},
              'workdir': '/',
              'labels': {'label1': 'foo'},
              'hints': {'hint1': 'bar'},
              'restart_policy': 'no',
              'security_groups': ['test'],
              'auto_remove': True,
              'runtime': 'runc',
              'hostname': 'testhost',
              'disk': '20',
              'auto_heal': False,
              'privileged': False,
              'healthcheck': {}
              }

CONTAINER2 = {'id': '1235',
              'uuid': 'c7f9da0f-581b-4586-8d0d-a6c894822165',
              'name': 'test2',
              'image_pull_policy': 'ifnotpresent',
              'image': 'cirros',
              'command': 'sleep 100000000',
              'cpu': '1',
              'memory': '256',
              'environment': {'hostname': 'zunsystem'},
              'workdir': '/',
              'labels': {'label2': 'foo'},
              'hints': {'hint2': 'bar'},
              'restart_policy': 'on-failure:5',
              'security_groups': ['test'],
              'auto_remove': False,
              'runtime': 'runc',
              'hostname': 'testhost',
              'auto_heal': False,
              'privileged': True,
              'healthcheck': {}
              }

NETWORK1 = {'net_id': '99e90853-e1fd-4c57-a116-9e335deaa592',
            'port_id': '83f39a10-45c8-4463-a274-5a7cda3e6c97',
            'fixed_ips': [{
                'ip_address': '10.0.0.7', 'version': 4,
                'subnet_id': '5899aa85-c98f-4d1d-bc8f-99fed7bde5b9'}]
            }


CREATE_CONTAINER1 = copy.deepcopy(CONTAINER1)
del CREATE_CONTAINER1['id']
del CREATE_CONTAINER1['uuid']

force_delete1 = False
force_delete2 = True
all_projects = True
signal = "SIGTERM"
name = "new-name"
timeout = 10
tty_height = "56"
tty_width = "121"
path = "/tmp/test.txt"
data = "/tmp/test.tar"
repo = "repo-test"
tag = "tag-test"
security_group = "testsg"

fake_responses = {
    '/v1/containers':
    {
        'GET': (
            {},
            {'containers': [CONTAINER1, CONTAINER2]},
        ),
        'POST': (
            {},
            CREATE_CONTAINER1,
        ),
    },
    '/v1/containers/?limit=2':
    {
        'GET': (
            {},
            {'containers': [CONTAINER1, CONTAINER2]},
        ),
    },
    '/v1/containers/?marker=%s' % CONTAINER2['uuid']:
    {
        'GET': (
            {},
            {'containers': [CONTAINER1, CONTAINER2]},
        ),
    },
    '/v1/containers/?limit=2&marker=%s' % CONTAINER2['uuid']:
    {
        'GET': (
            {},
            {'containers': [CONTAINER1, CONTAINER2]},
        ),
    },
    '/v1/containers/?sort_dir=asc':
    {
        'GET': (
            {},
            {'containers': [CONTAINER1, CONTAINER2]},
        ),
    },
    '/v1/containers/?sort_key=uuid':
    {
        'GET': (
            {},
            {'containers': [CONTAINER1, CONTAINER2]},
        ),
    },
    '/v1/containers/?sort_key=uuid&sort_dir=desc':
    {
        'GET': (
            {},
            {'containers': [CONTAINER1, CONTAINER2]},
        ),
    },
    '/v1/containers/%s' % CONTAINER1['id']:
    {
        'GET': (
            {},
            CONTAINER1
        ),
    },
    '/v1/containers/%s' % CONTAINER1['name']:
    {
        'GET': (
            {},
            CONTAINER1
        ),
    },
    '/v1/containers/%s/start' % CONTAINER1['id']:
    {
        'POST': (
            {},
            None,
        ),
    },
    '/v1/containers/%s?force=%s' % (CONTAINER1['id'], force_delete1):
    {
        'DELETE': (
            {},
            None,
        ),
    },
    '/v1/containers/%s?force=%s' % (CONTAINER1['id'], force_delete2):
    {
        'DELETE': (
            {},
            None,
        ),
    },
    '/v1/containers/%s?all_projects=%s' % (CONTAINER1['id'], all_projects):
    {
        'DELETE': (
            {},
            None,
        ),
    },
    '/v1/containers/%s/stop?timeout=10' % CONTAINER1['id']:
    {
        'POST': (
            {},
            None,
        ),
    },
    '/v1/containers/%s/reboot?timeout=10' % CONTAINER1['id']:
    {
        'POST': (
            {},
            None,
        ),
    },
    '/v1/containers/%s/pause' % CONTAINER1['id']:
    {
        'POST': (
            {},
            None,
        ),
    },
    '/v1/containers/%s/unpause' % CONTAINER1['id']:
    {
        'POST': (
            {},
            None,
        ),
    },
    '/v1/containers/%s/logs?%s'
    % (CONTAINER1['id'], parse.urlencode({'stdout': True, 'stderr': True,
                                          'timestamps': False, 'tail': 'all',
                                          'since': None})):
    {
        'GET': (
            {},
            None,
        ),
    },
    '/v1/containers/%s/execute?%s'
    % (CONTAINER1['id'], parse.urlencode({'command': CONTAINER1['command']})):
    {
        'POST': (
            {},
            None,
        ),
    },
    '/v1/containers/%s/execute?%s'
    % (CONTAINER1['id'], parse.urlencode({'command': CONTAINER1['command'],
                                          'run': False})):
    {
        'POST': (
            {},
            {'proxy_url': 'ws://proxy.example:6784/?token=t'},
        ),
    },
    '/v1/containers/%s/execute?%s'
    % (CONTAINER1['id'], parse.urlencode({'command': "sh -c 'echo hello'",
                                          'run': False})):
    {
        'POST': (
            {},
            {'proxy_url': 'ws://proxy.example:6784/?token=t'},
        ),
    },
    '/v1/containers/%s/execute?%s'
    % (CONTAINER1['id'], parse.urlencode({'command': 'generate-results',
                                          'run': False})):
    {
        'POST': (
            {},
            {'proxy_url': 'ws://proxy.example:6784/?token=t'},
        ),
    },
    '/v1/containers/%s/kill?%s' % (CONTAINER1['id'],
                                   parse.urlencode({'signal': signal})):
    {
        'POST': (
            {},
            None,
        ),
    },
    '/v1/containers?run=true':
    {
        'POST': (
            {},
            CREATE_CONTAINER1,
        ),
    },
    '/v1/containers/%s/rename?%s' % (CONTAINER1['id'],
                                     parse.urlencode({'name': name})):
    {
        'POST': (
            {},
            None,
        ),
    },
    '/v1/containers/%s/attach' % CONTAINER1['id']:
    {
        'GET': (
            {},
            None,
        ),
    },
    '/v1/containers/%s/resize?w=%s&h=%s'
    % (CONTAINER1['id'], tty_width, tty_height):
    {
        'POST': (
            {},
            None,
        ),
    },
    '/v1/containers/%s/resize?h=%s&w=%s'
    % (CONTAINER1['id'], tty_height, tty_width):
    {
        'POST': (
            {},
            None,
        ),
    },
    '/v1/containers/%s/top?ps_args=None' % (CONTAINER1['id']):
    {
        'GET': (
            {},
            None,
        ),
    },
    '/v1/containers/%s/get_archive?%s'
    % (CONTAINER1['id'], parse.urlencode({'path': path})):
    {
        'GET': (
            {},
            {'data': data},
        ),
    },
    '/v1/containers/%s/put_archive?%s'
    % (CONTAINER1['id'], parse.urlencode({'path': path})):
    {
        'POST': (
            {},
            None,
        ),
    },
    '/v1/containers/%s/stats?%s'
    % (CONTAINER1['id'], parse.urlencode({'decode': False,
                                          'stream': False})):
    {
        'GET': (
            {},
            None,
        ),
    },
    '/v1/containers/%s/commit?%s'
    % (CONTAINER1['id'], parse.urlencode({'repository': repo,
                                          'tag': tag})):
    {
        'POST': (
            {},
            None,
        ),
    },
    '/v1/containers/%s/add_security_group?%s'
    % (CONTAINER1['id'], parse.urlencode({'name': security_group})):
    {
        'POST': (
            {},
            None,
        ),
    },
    '/v1/containers/%s/network_detach?%s'
    % (CONTAINER1['id'], parse.urlencode({'network': 'neutron_network'})):
    {
        'POST': (
            {},
            None,
        ),
    },
    '/v1/containers/%s/network_attach?%s'
    % (CONTAINER1['id'], parse.urlencode({'network': 'neutron_network'})):
    {
        'POST': (
            {},
            None,
        ),
    },
    '/v1/containers/%s/network_list'
    % (CONTAINER1['id']):
    {
        'GET': (
            {},
            {'networks': NETWORK1},
        ),
    },
    '/v1/containers/%s/remove_security_group?%s'
    % (CONTAINER1['id'], parse.urlencode({'name': security_group})):
    {
        'POST': (
            {},
            None,
        ),
    },
    '/v1/containers/%s/rebuild?image=cirros'
    % (CONTAINER1['id']):
    {
        'POST': (
            {},
            None,
        ),
    },
}


class ContainerManagerTest(testtools.TestCase):

    def setUp(self):
        super(ContainerManagerTest, self).setUp()
        self.api = utils.FakeAPI(fake_responses)
        self.mgr = containers.ContainerManager(self.api)

    def test_container_create(self):
        containers = self.mgr.create(**CREATE_CONTAINER1)
        expect = [
            ('POST', '/v1/containers', {}, CREATE_CONTAINER1)
        ]
        self.assertEqual(expect, self.api.calls)
        self.assertTrue(containers)

    def test_container_create_fail(self):
        create_container_fail = copy.deepcopy(CREATE_CONTAINER1)
        create_container_fail["wrong_key"] = "wrong"
        self.assertRaisesRegex(exceptions.InvalidAttribute,
                               ("Key must be in %s" %
                                ','.join(containers.CREATION_ATTRIBUTES)),
                               self.mgr.create, **create_container_fail)
        self.assertEqual([], self.api.calls)

    def test_containers_list(self):
        containers = self.mgr.list()
        expect = [
            ('GET', '/v1/containers', {}, None),
        ]
        self.assertEqual(expect, self.api.calls)
        self.assertThat(containers, matchers.HasLength(2))

    def _test_containers_list_with_filters(self, limit=None, marker=None,
                                           sort_key=None, sort_dir=None,
                                           expect=[]):
        containers_filter = self.mgr.list(limit=limit, marker=marker,
                                          sort_key=sort_key,
                                          sort_dir=sort_dir)
        self.assertEqual(expect, self.api.calls)
        self.assertThat(containers_filter, matchers.HasLength(2))

    def test_containers_list_with_limit(self):
        expect = [
            ('GET', '/v1/containers/?limit=2', {}, None),
        ]
        self._test_containers_list_with_filters(
            limit=2,
            expect=expect)

    def test_containers_list_with_marker(self):
        expect = [
            ('GET', '/v1/containers/?marker=%s' % CONTAINER2['uuid'],
             {}, None),
        ]
        self._test_containers_list_with_filters(
            marker=CONTAINER2['uuid'],
            expect=expect)

    def test_containers_list_with_marker_limit(self):
        expect = [
            ('GET', '/v1/containers/?limit=2&marker=%s' % CONTAINER2['uuid'],
             {}, None),
        ]
        self._test_containers_list_with_filters(
            limit=2, marker=CONTAINER2['uuid'],
            expect=expect)

    def test_coontainer_list_with_sort_dir(self):
        expect = [
            ('GET', '/v1/containers/?sort_dir=asc', {}, None),
        ]
        self._test_containers_list_with_filters(
            sort_dir='asc',
            expect=expect)

    def test_container_list_with_sort_key(self):
        expect = [
            ('GET', '/v1/containers/?sort_key=uuid', {}, None),
        ]
        self._test_containers_list_with_filters(
            sort_key='uuid',
            expect=expect)

    def test_container_list_with_sort_key_dir(self):
        expect = [
            ('GET', '/v1/containers/?sort_key=uuid&sort_dir=desc', {}, None),
        ]
        self._test_containers_list_with_filters(
            sort_key='uuid', sort_dir='desc',
            expect=expect)

    def test_container_show_by_id(self):
        container = self.mgr.get(CONTAINER1['id'])
        expect = [
            ('GET', '/v1/containers/%s' % CONTAINER1['id'], {}, None)
        ]
        self.assertEqual(expect, self.api.calls)
        self.assertEqual(CONTAINER1['name'], container.name)
        self.assertEqual(CONTAINER1['uuid'], container.uuid)

    def test_container_show_by_name(self):
        container = self.mgr.get(CONTAINER1['name'])
        expect = [
            ('GET', '/v1/containers/%s' % CONTAINER1['name'], {}, None)
        ]
        self.assertEqual(expect, self.api.calls)
        self.assertEqual(CONTAINER1['name'], container.name)
        self.assertEqual(CONTAINER1['uuid'], container.uuid)

    def test_containers_start(self):
        containers = self.mgr.start(CONTAINER1['id'])
        expect = [
            ('POST', '/v1/containers/%s/start' % CONTAINER1['id'],
             {'Content-Length': '0'}, None)
        ]
        self.assertEqual(expect, self.api.calls)
        self.assertTrue(containers)

    def test_containers_delete(self):
        containers = self.mgr.delete(CONTAINER1['id'], force=force_delete1)
        expect = [
            ('DELETE', '/v1/containers/%s?force=%s' % (CONTAINER1['id'],
                                                       force_delete1),
             {}, None)
        ]
        self.assertEqual(expect, self.api.calls)
        self.assertIsNone(containers)

    def test_containers_delete_with_force(self):
        containers = self.mgr.delete(CONTAINER1['id'], force=force_delete2)
        expect = [
            ('DELETE', '/v1/containers/%s?force=%s' % (CONTAINER1['id'],
                                                       force_delete2),
             {}, None)
        ]
        self.assertEqual(expect, self.api.calls)
        self.assertIsNone(containers)

    def test_containers_delete_with_all_projects(self):
        containers = self.mgr.delete(CONTAINER1['id'],
                                     all_projects=all_projects)
        expect = [
            ('DELETE', '/v1/containers/%s?all_projects=%s' % (CONTAINER1['id'],
                                                              all_projects),
             {}, None)
        ]
        self.assertEqual(expect, self.api.calls)
        self.assertIsNone(containers)

    def test_containers_stop(self):
        containers = self.mgr.stop(CONTAINER1['id'], timeout)
        expect = [
            ('POST', '/v1/containers/%s/stop?timeout=10' % CONTAINER1['id'],
             {'Content-Length': '0'}, None)
        ]
        self.assertEqual(expect, self.api.calls)
        self.assertTrue(containers)

    def test_containers_restart(self):
        containers = self.mgr.restart(CONTAINER1['id'], timeout)
        expect = [
            ('POST', '/v1/containers/%s/reboot?timeout=10' % CONTAINER1['id'],
             {'Content-Length': '0'}, None)
        ]
        self.assertEqual(expect, self.api.calls)
        self.assertTrue(containers)

    def test_containers_pause(self):
        containers = self.mgr.pause(CONTAINER1['id'])
        expect = [
            ('POST', '/v1/containers/%s/pause' % CONTAINER1['id'],
             {'Content-Length': '0'}, None)
        ]
        self.assertEqual(expect, self.api.calls)
        self.assertTrue(containers)

    def test_containers_unpause(self):
        containers = self.mgr.unpause(CONTAINER1['id'])
        expect = [
            ('POST', '/v1/containers/%s/unpause' % CONTAINER1['id'],
             {'Content-Length': '0'}, None)
        ]
        self.assertEqual(expect, self.api.calls)
        self.assertTrue(containers)

    def test_containers_logs(self):
        containers = self.mgr.logs(CONTAINER1['id'], stdout=True, stderr=True,
                                   timestamps=False, tail='all', since=None)
        expect = [
            ('GET', '/v1/containers/%s/logs?%s'
             % (CONTAINER1['id'], parse.urlencode({'stdout': True,
                                                   'stderr': True,
                                                   'timestamps': False,
                                                   'tail': 'all',
                                                   'since': None})),
             {'Content-Length': '0'}, None)
        ]
        self.assertEqual(expect, self.api.calls)
        self.assertIsNone(containers)

    def test_containers_execute(self):
        containers = self.mgr.execute(CONTAINER1['id'],
                                      command=CONTAINER1['command'])
        expect = [
            ('POST', '/v1/containers/%s/execute?%s'
             % (CONTAINER1['id'], parse.urlencode({'command':
                                                   CONTAINER1['command']})),
             {'Content-Length': '0'}, None)
        ]
        self.assertEqual(expect, self.api.calls)
        self.assertIsNone(containers)

    def _execute_run(self, connect, args, exit_code=0, **kwargs):
        def stream(*, stdout: BinaryIO, stderr: BinaryIO, **kwargs) -> int:
            stdout.write(b'out\n')
            stderr.write(b'err\n')
            return exit_code

        connect.return_value.stream.side_effect = stream
        return self.mgr.execute_run(CONTAINER1['id'], args, **kwargs)

    @mock.patch('zunclient.common.websocketclient.k8s_exec.connect')
    def test_containers_execute_run(self, connect):
        result = self._execute_run(connect, CONTAINER1['command'],
                                   exit_code=3)
        expect = [
            ('POST', '/v1/containers/%s/execute?%s'
             % (CONTAINER1['id'], parse.urlencode({'command':
                                                   CONTAINER1['command'],
                                                   'run': False})),
             {'Content-Length': '0'}, None)
        ]
        self.assertEqual(expect, self.api.calls)
        connect.assert_called_once_with('ws://proxy.example:6784/?token=t')
        self.assertEqual(CONTAINER1['command'], result.args)
        self.assertEqual(3, result.returncode)
        self.assertEqual(b'out\n', result.stdout)
        self.assertEqual(b'err\n', result.stderr)
        self.assertIn('returncode=3', repr(result))
        connect.return_value.close.assert_called_once_with()

    @mock.patch('zunclient.common.websocketclient.k8s_exec.connect')
    def test_containers_execute_run_list(self, connect):
        args = ['sh', '-c', 'echo hello']
        result = self._execute_run(connect, args)
        self.assertEqual(
            '/v1/containers/%s/execute?%s'
            % (CONTAINER1['id'], parse.urlencode({
                'command': "sh -c 'echo hello'", 'run': False})),
            self.api.calls[0][1])
        self.assertEqual(args, result.args)

    @mock.patch('zunclient.common.websocketclient.k8s_exec.connect')
    def test_containers_execute_run_check(self, connect):
        e = self.assertRaises(exceptions.CommandFailed,
                              self._execute_run, connect,
                              CONTAINER1['command'], exit_code=3,
                              check=True)
        self.assertEqual(3, e.returncode)
        self.assertEqual(b'err\n', e.stderr)
        self.assertEqual(
            "Command 'sh -c \"echo hello\"' in container 1234 returned "
            "non-zero exit status 3", str(e))
        result = self._execute_run(connect, CONTAINER1['command'],
                                   check=True)
        self.assertEqual(0, result.returncode)

    @mock.patch('zunclient.common.websocketclient.k8s_exec.connect')
    def test_execute_run_redirects_stdout_on_failure(self, connect):
        out = io.BytesIO()

        error = self.assertRaises(
            exceptions.CommandFailed, self._execute_run, connect,
            CONTAINER1['command'], stdout=out, exit_code=3, check=True)

        self.assertEqual(b'out\n', out.getvalue())
        self.assertIsNone(error.stdout)
        self.assertEqual(b'err\n', error.stderr)
        self.assertEqual(3, error.returncode)

    @mock.patch('zunclient.common.websocketclient.k8s_exec.connect')
    def test_execute_run_redirects_stderr(self, connect):
        errors = io.BytesIO()

        result = self._execute_run(connect, CONTAINER1['command'],
                                   stderr=errors)

        self.assertEqual(b'out\n', result.stdout)
        self.assertIsNone(result.stderr)
        self.assertEqual(b'err\n', errors.getvalue())

    def test_execute_run_sends_input_and_captures_empty_stderr(self):
        def cat(id: str, args: list[str], *, stdin: BinaryIO,
                stdout: BinaryIO, stderr: BinaryIO) -> int:
            stdout.write(stdin.read())
            return 0

        source = io.BytesIO(b'sample')
        out = io.BytesIO()
        with mock.patch.object(self.mgr, 'execute_stream', side_effect=cat):
            result = self.mgr.execute_run(
                CONTAINER1['id'], ['cat'], stdin=source, stdout=out)

        self.assertFalse(source.closed)
        self.assertEqual(b'sample', out.getvalue())
        self.assertIsNone(result.stdout)
        self.assertEqual(b'', result.stderr)

    @mock.patch('websocket.create_connection')
    def test_containers_execute_run_closes_on_error(self, connect):
        session = connect.return_value
        session.recv_data.return_value = (websocket.ABNF.OPCODE_CLOSE, b'')
        self.assertRaises(exceptions.SessionError, self.mgr.execute_run,
                          CONTAINER1['id'], CONTAINER1['command'])
        session.close.assert_called_once_with()

    @mock.patch('websocket.create_connection')
    def test_execute_stream_writes_stdout_to_file(self, connect):
        tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, tmp)
        path = os.path.join(tmp, 'output.txt')

        binary = websocket.ABNF.OPCODE_BINARY
        first_line = (binary, b'\x01first\n')
        second_line = (binary, b'\x01second\n')
        success = (binary, b'\x03{"status":"Success"}')
        close = (websocket.ABNF.OPCODE_CLOSE, b'')

        def messages():
            yield first_line
            with open(path, 'rb') as results:
                self.assertEqual(b'first\n', results.read())
            yield second_line
            yield success
            yield close

        connect.return_value.recv_data.side_effect = messages()
        with open(path, 'wb') as output:
            code = self.mgr.execute_stream(
                CONTAINER1['id'], ['generate-results'], stdout=output)
            self.assertFalse(output.closed)

        self.assertEqual(0, code)
        with open(path, 'rb') as results:
            self.assertEqual(b'first\nsecond\n', results.read())

    def test_cancel_before_execution_skips_request(self):
        cancel = threading.Event()
        cancel.set()

        self.assertRaises(futures.CancelledError, self.mgr.execute_stream,
                          CONTAINER1['id'], ['sh'], cancel=cancel)
        self.assertEqual([], self.api.calls)

    @mock.patch('websocket.create_connection')
    def test_cancel_while_waiting_for_zun_skips_connection(self, connect):
        cancel = threading.Event()

        def execute(*args, **kwargs):
            cancel.set()
            return {'proxy_url': 'ws://proxy.example/'}

        with mock.patch.object(self.mgr, 'execute', side_effect=execute):
            self.assertRaises(futures.CancelledError, self.mgr.execute_stream,
                              CONTAINER1['id'], ['sh'], cancel=cancel)
        connect.assert_not_called()

    def _execute_url(self, **qparams):
        return '/v1/containers/%s/execute?%s' % (CONTAINER1['id'],
                                                 parse.urlencode(qparams))

    @mock.patch('zunclient.common.websocketclient.k8s_exec.connect')
    def test_execute_stream_requests_stdin_without_a_terminal(self, connect):
        url = self._execute_url(command='wc -c', run=False,
                                interactive=True, tty=False)
        reply = ({}, {'proxy_url': 'wss://proxy'})
        api = utils.FakeAPI({url: {'POST': reply}})
        mgr = containers.ContainerManager(api)
        stdin = io.BytesIO(b'abc')

        mgr.execute_stream(CONTAINER1['id'], ['wc', '-c'], stdin=stdin)

        connect.return_value.stream.assert_called_once_with(
            stdin=stdin, stdout=None, stderr=None, sizes=None, cancel=None)

    @mock.patch('zunclient.common.websocketclient.k8s_exec.connect')
    def test_execute_stream_requests_a_shell_with_resize_events(self, connect):
        url = self._execute_url(command='sh', run=False,
                                interactive=True, tty=True)
        reply = ({}, {'proxy_url': 'wss://proxy'})
        api = utils.FakeAPI({url: {'POST': reply}})
        mgr = containers.ContainerManager(api)
        sizes = queue.SimpleQueue()
        sizes.put((80, 24))
        stdin = io.BytesIO(b'exit\n')

        mgr.execute_stream(CONTAINER1['id'], ['sh'], stdin=stdin,
                           tty=True, sizes=sizes)

        connect.return_value.stream.assert_called_once_with(
            stdin=stdin, stdout=None, stderr=None, sizes=sizes, cancel=None)

    @mock.patch('websocket.create_connection')
    def test_execute_stream_sends_size_without_stdin(self, connect):
        url = self._execute_url(command='stty size', run=False, tty=True)
        reply = ({}, {'proxy_url': 'wss://proxy'})
        api = utils.FakeAPI({url: {'POST': reply}})
        mgr = containers.ContainerManager(api)
        sizes = queue.SimpleQueue()
        sizes.put((80, 24))
        sent = queue.Queue()
        connect.return_value.send_binary.side_effect = sent.put

        def command():
            self.assertEqual(b'\x04', sent.get(timeout=2)[:1])
            yield websocket.ABNF.OPCODE_BINARY, b'\x03{"status":"Success"}'
            yield websocket.ABNF.OPCODE_CLOSE, b''

        connect.return_value.recv_data.side_effect = command()
        code = mgr.execute_stream(CONTAINER1['id'], ['stty', 'size'],
                                  tty=True, sizes=sizes)
        self.assertEqual(0, code)

    def test_execute_stream_requires_api_1_42_for_stdin_without_a_tty(self):
        self.api.api_version = api_versions.APIVersion('1.41')
        self.assertRaises(exceptions.UnsupportedVersion,
                          self.mgr.execute_stream, CONTAINER1['id'], ['wc'],
                          stdin=io.BytesIO(b'abc'))
        self.assertEqual([], self.api.calls)

    def test_containers_execute_interactive_sends_tty_from_1_42(self):
        url = self._execute_url(command='sh', interactive=True, run=False,
                                tty=True)
        api = utils.FakeAPI({url: {'POST': ({}, None)}})
        mgr = containers.ContainerManager(api)
        mgr.execute(CONTAINER1['id'], command='sh', interactive=True,
                    run=False)
        self.assertEqual([('POST', url, {'Content-Length': '0'}, None)],
                         api.calls)

    def test_containers_execute_keeps_explicit_tty(self):
        url = self._execute_url(command='sh', interactive=True, run=False,
                                tty=False)
        api = utils.FakeAPI({url: {'POST': ({}, None)}})
        mgr = containers.ContainerManager(api)
        mgr.execute(CONTAINER1['id'], command='sh', interactive=True,
                    run=False, tty=False)
        self.assertEqual([('POST', url, {'Content-Length': '0'}, None)],
                         api.calls)

    def test_containers_execute_sends_no_tty_before_1_42(self):
        url = self._execute_url(command='sh', interactive=True, run=False)
        api = utils.FakeAPI({url: {'POST': ({}, None)}})
        api.api_version = api_versions.APIVersion('1.41')
        mgr = containers.ContainerManager(api)
        mgr.execute(CONTAINER1['id'], command='sh', interactive=True,
                    run=False)
        self.assertEqual([('POST', url, {'Content-Length': '0'}, None)],
                         api.calls)

    def test_containers_kill(self):
        containers = self.mgr.kill(CONTAINER1['id'], signal)
        expect = [
            ('POST', '/v1/containers/%s/kill?%s'
             % (CONTAINER1['id'], parse.urlencode({'signal': signal})),
             {'Content-Length': '0'}, None)
        ]
        self.assertEqual(expect, self.api.calls)
        self.assertIsNone(containers)

    def test_container_run(self):
        containers = self.mgr.run(**CREATE_CONTAINER1)
        expect = [
            ('POST', '/v1/containers?run=true', {}, CREATE_CONTAINER1)
        ]
        self.assertEqual(expect, self.api.calls)
        self.assertTrue(containers)

    def test_container_run_fail(self):
        run_container_fail = copy.deepcopy(CREATE_CONTAINER1)
        run_container_fail["wrong_key"] = "wrong"
        self.assertRaisesRegex(exceptions.InvalidAttribute,
                               ("Key must be in %s" %
                                ','.join(containers.CREATION_ATTRIBUTES)),
                               self.mgr.run, **run_container_fail)
        self.assertEqual([], self.api.calls)

    def test_containers_rename(self):
        containers = self.mgr.rename(CONTAINER1['id'], name)
        expect = [
            ('POST', '/v1/containers/%s/rename?%s'
             % (CONTAINER1['id'], parse.urlencode({'name': name})),
             {'Content-Length': '0'}, None)
        ]
        self.assertEqual(expect, self.api.calls)
        self.assertTrue(containers)

    def test_containers_attach(self):
        containers = self.mgr.attach(CONTAINER1['id'])
        expect = [
            ('GET', '/v1/containers/%s/attach' % CONTAINER1['id'],
             {'Content-Length': '0'}, None)
        ]
        self.assertEqual(expect, self.api.calls)
        self.assertIsNone(containers)

    def test_containers_resize(self):
        containers = self.mgr.resize(CONTAINER1['id'], tty_width, tty_height)
        expects = []
        expects.append([
            ('POST', '/v1/containers/%s/resize?w=%s&h=%s'
             % (CONTAINER1['id'], tty_width, tty_height),
             {'Content-Length': '0'}, None)
        ])
        expects.append([
            ('POST', '/v1/containers/%s/resize?h=%s&w=%s'
             % (CONTAINER1['id'], tty_height, tty_width),
             {'Content-Length': '0'}, None)
        ])
        self.assertTrue(self.api.calls in expects)
        self.assertIsNone(containers)

    def test_containers_top(self):
        containers = self.mgr.top(CONTAINER1['id'])
        expect = [
            ('GET', '/v1/containers/%s/top?ps_args=None' % CONTAINER1['id'],
             {'Content-Length': '0'}, None)
        ]
        self.assertEqual(expect, self.api.calls)
        self.assertIsNone(containers)

    def test_containers_get_archive(self):
        response = self.mgr.get_archive(CONTAINER1['id'], path)
        expect = [
            ('GET', '/v1/containers/%s/get_archive?%s'
             % (CONTAINER1['id'], parse.urlencode({'path': path})),
             {'Content-Length': '0'}, None)
        ]
        self.assertEqual(expect, self.api.calls)
        self.assertEqual(zun_utils.decode_file_data(data), response['data'])

    def test_containers_put_archive(self):
        response = self.mgr.put_archive(CONTAINER1['id'], path, data)
        expect = [
            ('POST', '/v1/containers/%s/put_archive?%s'
             % (CONTAINER1['id'], parse.urlencode({'path': path})),
             {'Content-Length': '0'},
             {'data': zun_utils.encode_file_data(data)})
        ]
        self.assertEqual(expect, self.api.calls)
        self.assertTrue(response)

    def test_containers_commit(self):
        containers = self.mgr.commit(CONTAINER1['id'], repo, tag)
        expect = [
            ('POST', '/v1/containers/%s/commit?%s' % (CONTAINER1['id'],
             parse.urlencode({'repository': repo, 'tag': tag})),
             {'Content-Length': '0'}, None)
        ]
        self.assertEqual(expect, self.api.calls)
        self.assertIsNone(containers)

    def test_containers_add_security_group(self):
        containers = self.mgr.add_security_group(
            CONTAINER1['id'], security_group)
        expect = [
            ('POST', '/v1/containers/%s/add_security_group?%s'
             % (CONTAINER1['id'],
                parse.urlencode({'name': security_group})),
                {'Content-Length': '0'}, None)
        ]
        self.assertEqual(expect, self.api.calls)
        self.assertTrue(containers)

    def test_containers_network_detach(self):
        containers = self.mgr.network_detach(
            CONTAINER1['id'], network='neutron_network')
        expect = [
            ('POST', '/v1/containers/%s/network_detach?%s'
             % (CONTAINER1['id'],
                parse.urlencode({'network': 'neutron_network'})),
                {'Content-Length': '0'}, None)
        ]
        self.assertEqual(expect, self.api.calls)
        self.assertTrue(containers)

    def test_containers_network_attach(self):
        containers = self.mgr.network_attach(
            CONTAINER1['id'], network='neutron_network')
        expect = [
            ('POST', '/v1/containers/%s/network_attach?%s'
             % (CONTAINER1['id'],
                parse.urlencode({'network': 'neutron_network'})),
                {'Content-Length': '0'}, None)
        ]
        self.assertEqual(expect, self.api.calls)
        self.assertTrue(containers)

    def test_containers_network_list(self):
        networks = self.mgr.network_list(CONTAINER1['id'])
        expect = [
            ('GET', '/v1/containers/%s/network_list'
             % (CONTAINER1['id']), {}, None)
        ]
        self.assertEqual(expect, self.api.calls)
        self.assertTrue(networks)

    def test_containers_remove_security_group(self):
        containers = self.mgr.remove_security_group(
            CONTAINER1['id'], security_group)
        expect = [
            ('POST', '/v1/containers/%s/remove_security_group?%s'
             % (CONTAINER1['id'],
                parse.urlencode({'name': security_group})),
                {'Content-Length': '0'}, None)
        ]
        self.assertEqual(expect, self.api.calls)
        self.assertTrue(containers)

    def test_containers_rebuild(self):
        opts = {'image': 'cirros'}
        self.mgr.rebuild(CONTAINER1['id'], **opts)
        expect = [
            ('POST',
             '/v1/containers/%s/rebuild?image=cirros'
             % (CONTAINER1['id']),
             {'Content-Length': '0'}, None)
        ]
        self.assertEqual(expect, self.api.calls)


@mock.patch.object(containers.ContainerManager, 'execute_stream')
class CopyFromTest(testtools.TestCase):

    def setUp(self):
        super(CopyFromTest, self).setUp()
        self.mgr = containers.ContainerManager(utils.FakeAPI({}))
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tmp)
        self.dest = os.path.join(self.tmp, 'dest')
        os.mkdir(self.dest)

    def tar_output(self, execute_stream, data, *, exit_code=0):
        def stream(id, args, *, stdout, cancel):
            stdout.write(data)
            return exit_code

        execute_stream.side_effect = stream

    def archive(self, execute_stream, *members):
        self.tar_output(execute_stream, tar_archive(*members))

    def test_copy_from_extracts_a_directory_with_links(self, execute_stream):
        self.archive(
            execute_stream,
            member('data', type=tarfile.DIRTYPE, mode=0o755),
            member('data/a.txt', b'hello\n'),
            member('data/b.txt', type=tarfile.LNKTYPE, linkname='data/a.txt'),
            member('data/bin', type=tarfile.SYMTYPE, linkname='/usr/bin'))
        self.mgr.copy_from('1234', '/srv/data/', self.dest)
        execute_stream.assert_called_once_with(
            '1234', ['tar', 'cf', '-', '-C', '/srv', '--', 'data'],
            stdout=mock.ANY, cancel=mock.ANY)
        data = os.path.join(self.dest, 'data')
        with open(os.path.join(data, 'a.txt'), 'rb') as f:
            self.assertEqual(b'hello\n', f.read())
        with open(os.path.join(data, 'b.txt'), 'rb') as f:
            self.assertEqual(b'hello\n', f.read())
        self.assertEqual('/usr/bin', os.readlink(os.path.join(data, 'bin')))

    def test_copy_from_root_passes_dot_to_tar(self, execute_stream):
        self.archive(execute_stream)
        self.mgr.copy_from('1234', '/', self.dest)
        execute_stream.assert_called_once_with(
            '1234', ['tar', 'cf', '-', '-C', '/', '--', '.'],
            stdout=mock.ANY, cancel=mock.ANY)

    def test_copy_from_cancels_tar_when_extraction_fails(self, execute_stream):
        cancelled = False

        def wait_for_cancel(id, args, *, stdout, cancel):
            nonlocal cancelled
            stdout.write(tar_archive(member('../escape', b'x')))
            stdout.flush()
            cancelled = cancel.wait(2)
            return 0

        execute_stream.side_effect = wait_for_cancel
        self.assertRaises(tarfile.OutsideDestinationError,
                          self.mgr.copy_from, '1234', 'data', self.dest)
        self.assertTrue(cancelled, "The worker waited for tar after failure")

    def test_copy_from_refuses_path_outside_dest(self, execute_stream):
        self.archive(execute_stream, member('../escape.txt', b'x'))
        self.assertRaises(tarfile.OutsideDestinationError,
                          self.mgr.copy_from, '1234', 'f', self.dest)
        self.assertFalse(
            os.path.exists(os.path.join(self.tmp, 'escape.txt')))

    def test_copy_from_refuses_hard_link_outside_dest(self, execute_stream):
        outside = os.path.join(self.tmp, 'outside.txt')
        with open(outside, 'w') as f:
            f.write('original')
        # A link to a file outside dest, then a file written through it.
        self.archive(
            execute_stream,
            member('x', type=tarfile.LNKTYPE, linkname='../outside.txt'),
            member('x', b'PWNED'))
        self.assertRaises(tarfile.LinkOutsideDestinationError,
                          self.mgr.copy_from, '1234', 'f', self.dest)
        with open(outside) as f:
            self.assertEqual('original', f.read())

    def test_copy_from_refuses_writing_through_external_symlink(
            self, execute_stream):
        outside = os.path.join(self.tmp, 'outside.txt')
        with open(outside, 'w') as f:
            f.write('original')
        self.archive(
            execute_stream,
            member('link', type=tarfile.SYMTYPE, linkname=self.tmp),
            member('link/outside.txt', b'PWNED'))
        self.assertRaises(tarfile.OutsideDestinationError,
                          self.mgr.copy_from, '1234', 'f', self.dest)
        with open(outside) as f:
            self.assertEqual('original', f.read())

    def test_copy_from_refuses_fifo(self, execute_stream):
        # If a later archive member has the same name as the FIFO,
        # opening it for writing could block indefinitely waiting for
        # a reader.
        self.archive(execute_stream, member('x', type=tarfile.FIFOTYPE))
        self.assertRaises(tarfile.SpecialFileError,
                          self.mgr.copy_from, '1234', 'f', self.dest)

    def test_copy_from_reports_tar_failure_without_an_archive(
            self, execute_stream):
        self.tar_output(execute_stream, b'', exit_code=2)

        exc = self.assertRaises(exceptions.CommandFailed,
                                self.mgr.copy_from, '1234', 'a.txt', self.dest)
        self.assertEqual(2, exc.returncode)

    def test_copy_from_reports_tar_failure_even_if_extraction_succeeds(
            self, execute_stream):
        # tar skips docs/private.txt because it lacks read permission.
        archive = tar_archive(member('docs/public.txt', b'hello\n'))
        self.tar_output(execute_stream, archive, exit_code=2)

        exc = self.assertRaises(exceptions.CommandFailed,
                                self.mgr.copy_from, '1234', 'docs', self.dest)
        self.assertEqual(2, exc.returncode)
        self.assertEqual(b'', exc.stdout)
        self.assertEqual(b'', exc.stderr)
        with open(os.path.join(self.dest, 'docs', 'public.txt'), 'rb') as f:
            self.assertEqual(b'hello\n', f.read())

    def test_copy_from_raises_session_error_without_an_exit_code(
            self, execute_stream):
        def disconnect_after_archive(id, args, *, stdout, cancel):
            stdout.write(tar_archive(member('a.txt', b'a')))
            raise exceptions.SessionError(reason='connection lost')

        execute_stream.side_effect = disconnect_after_archive
        self.assertRaises(exceptions.SessionError,
                          self.mgr.copy_from, '1234', 'a.txt', self.dest)

    def test_copy_from_rejects_an_archive_cut_off_inside_a_file(
            self, execute_stream):
        archive = tar_archive(member('a.txt', b'ab'))
        # Send one block for the header and only the first byte of the file.
        self.tar_output(execute_stream, archive[:tarfile.BLOCKSIZE + 1])

        self.assertRaises(tarfile.ReadError,
                          self.mgr.copy_from, '1234', 'a.txt', self.dest)


@mock.patch.object(containers.ContainerManager, 'execute_stream')
class CopyToTest(testtools.TestCase):

    def setUp(self):
        super().setUp()
        self.mgr = containers.ContainerManager(utils.FakeAPI({}))
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tmp)

    def test_copy_to_keeps_directory_name_when_source_ends_in_slash(
            self, execute_stream):
        src = os.path.join(self.tmp, 'inputs')
        os.mkdir(src)
        with open(os.path.join(src, 'file'), 'wb') as f:
            f.write(b'\x00\xff')

        def read_archive(id, args, *, stdin, cancel):
            with tarfile.open(fileobj=io.BytesIO(stdin.read())) as tar:
                uploaded = tar.extractfile('inputs/file')
                self.assertEqual(b'\x00\xff', uploaded.read())
            return 0

        execute_stream.side_effect = read_archive
        self.assertIsNone(self.mgr.copy_to('1234', src + '/', '/srv'))
        execute_stream.assert_called_once_with(
            '1234', ['tar', 'xf', '-', '-C', '/srv'], stdin=mock.ANY,
            cancel=mock.ANY)

    def test_copy_to_reports_missing_source_even_if_tar_succeeds(
            self, execute_stream):
        # bsdtar accepts an empty input stream as an empty archive.
        def read_until_eof(id, args, *, stdin, cancel):
            stdin.read()
            return 0

        execute_stream.side_effect = read_until_eof
        missing = os.path.join(self.tmp, 'missing')
        self.assertRaises(FileNotFoundError,
                          self.mgr.copy_to, '1234', missing, '/srv')

    def test_copy_to_cancels_tar_when_the_source_is_missing(
            self, execute_stream):
        def wait_for_exit_code(id, args, *, stdin, cancel):
            self.assertTrue(cancel.wait(2), "Still waiting for tar")
            raise futures.CancelledError()

        execute_stream.side_effect = wait_for_exit_code
        missing = os.path.join(self.tmp, 'missing')
        self.assertRaises(FileNotFoundError,
                          self.mgr.copy_to, '1234', missing, '/srv')

    def test_copy_to_reports_tar_failure_when_tar_reads_no_input(
            self, execute_stream):
        src = os.path.join(self.tmp, 'large')
        with open(src, 'wb') as f:
            f.truncate(2 * 1024 * 1024)  # More than the pipe can hold.
        # A missing destination can make tar exit before it reads stdin.
        execute_stream.return_value = 2

        exc = self.assertRaises(exceptions.CommandFailed,
                                self.mgr.copy_to, '1234', src, '/srv')
        self.assertEqual(2, exc.returncode)

    def test_copy_to_requires_api_1_42(self, execute_stream):
        self.mgr.api.api_version = api_versions.APIVersion('1.41')
        self.assertRaises(exceptions.UnsupportedVersion,
                          self.mgr.copy_to, '1234', self.tmp, '/srv')
        execute_stream.assert_not_called()
