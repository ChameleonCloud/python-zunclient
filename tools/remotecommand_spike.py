#!/usr/bin/env python3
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

"""Record how a Zun deployment's exec proxy behaves.

Runs each scenario against a running container and writes one JSON
transcript per scenario, plus a summary. The transcripts become test
fixtures for zunclient.remotecommand.

Usage:
    tools/remotecommand_spike.py --cloud CLOUD CONTAINER [SCENARIO ...]

CLOUD is an entry in clouds.yaml. The container needs sh, cat, head, wc,
date and stty. Exec URLs are credentials, so they are never printed or
written to the transcripts.
"""

import argparse
import base64
import json
import os
import pathlib
import shlex
import socket
import ssl
import time
import urllib.parse
import uuid

import openstack
import websocket

from zunclient import client as zun_client

V5 = 'v5.channel.k8s.io'


class Spike(object):

    def __init__(self, zun, container, out):
        self.zun = zun
        self.container = container
        self.out = out
        self.summary = {}

    def url(self, args, stdin=False, tty=False):
        response = self.zun.containers.execute(
            self.container, command=shlex.join(args), run=False,
            interactive=stdin, tty=tty)
        return response['proxy_url']

    def connect(self, url, subprotocols=(V5,)):
        ws = websocket.WebSocket(skip_utf8_validation=True)
        ws.connect(url, subprotocols=list(subprotocols))
        return ws

    def record(self, ws, sends=(), timeout=30):
        """Send messages, then read until the connection closes."""
        start = time.monotonic()
        log = []

        def note(direction, opcode, data):
            log.append({
                't': round(time.monotonic() - start, 3),
                'dir': direction,
                'opcode': opcode,
                'len': len(data),
                'channel': data[0] if data and opcode == 2 else None,
                'data': base64.b64encode(data[:4096]).decode(),
            })

        for message in sends:
            if isinstance(message, float):
                time.sleep(message)
                continue
            ws.send_binary(message)
            note('send', 2, message)
        ws.settimeout(timeout)
        while True:
            try:
                opcode, data = ws.recv_data(control_frame=True)
            except websocket.WebSocketTimeoutException:
                log.append({'t': timeout, 'event': 'timeout'})
                break
            except (OSError, websocket.WebSocketException) as e:
                log.append({'t': round(time.monotonic() - start, 3),
                            'event': 'error', 'error': repr(e)})
                break
            note('recv', opcode, data)
            if opcode == websocket.ABNF.OPCODE_CLOSE:
                break
        ws.close()
        return log

    def run(self, args):
        """Run a command; return its stdout (for checking side effects)."""
        log = self.record(self.connect(self.url(args)))
        return b''.join(base64.b64decode(m['data'])[1:] for m in log
                        if m.get('channel') == 1 and m['dir'] == 'recv')

    def save(self, name, transcript, result):
        path = self.out / ('%s.json' % name)
        path.write_text(json.dumps(transcript, indent=1))
        self.summary[name] = result
        print('%-14s %s' % (name, json.dumps(result)))

    # Scenarios. Each answers an open question in the design doc.

    def status(self):
        """Exact Status bytes, and how a missing executable is reported."""
        result = {}
        for name, args in [('exit_0', ['sh', '-c', 'exit 0']),
                           ('exit_3', ['sh', '-c', 'exit 3']),
                           ('signal_9', ['sh', '-c', 'kill -9 $$']),
                           ('missing', ['/nonexistent-spike'])]:
            log = self.record(self.connect(self.url(args)))
            status = [m for m in log if m.get('channel') == 3]
            result[name] = [base64.b64decode(m['data'])[1:].decode(
                'utf-8', 'replace') for m in status]
            self.save('status_' + name, log, result[name])

    def retry(self):
        """Does a failed connect attempt use up the URL?"""
        url = self.url(['sh', '-c', 'echo ran'])
        first = raw_request(url, upgrade=False)
        log = self.record(self.connect(url))
        self.save('retry_after_bad_request', log, {
            'bad_request_response': first,
            'second_connect_ran': any(m.get('channel') == 1 for m in log)})

        url = self.url(['sh', '-c', 'echo ran'])
        try:
            self.connect(url, subprotocols=()).close()
            first = 'connected'
        except websocket.WebSocketException as e:
            first = repr(e)
        try:
            log = self.record(self.connect(url))
        except websocket.WebSocketException as e:
            log = [{'event': 'connect failed', 'error': repr(e)}]
        self.save('retry_after_no_subprotocol', log, {
            'first': first,
            'second_connect_ran': any(m.get('channel') == 1 for m in log)})

    def start(self):
        """Does the command start before the client reads the 101?"""
        result = {}
        for name, read_response in [('closed_before_101', False),
                                    ('closed_after_101', True)]:
            marker = '/tmp/spike-start-%s' % uuid.uuid4().hex
            url = self.url(['sh', '-c', 'echo started > %s' % marker])
            response = raw_request(url, read_response=read_response)
            time.sleep(3)
            ran = self.run(['cat', marker]).strip() == b'started'
            result[name] = {'response': response, 'command_ran': ran}
        self.save('start', [], result)

    def disconnect(self):
        """On disconnect, is stdin closed? Is a TTY session hung up?"""
        token = uuid.uuid4().hex
        done = '/tmp/spike-eof-%s' % token
        url = self.url(['sh', '-c', 'cat >/dev/null; echo eof > %s' % done],
                       stdin=True)
        ws = self.connect(url)
        ws.send_binary(b'\x00hello\n')
        ws.sock.shutdown(socket.SHUT_RDWR)
        ws.sock.close()
        time.sleep(3)
        stdin_closed = self.run(['cat', done]).strip() == b'eof'

        hup = '/tmp/spike-hup-%s' % token
        alive = '/tmp/spike-alive-%s' % token
        script = ('trap "echo hup > %s; exit" HUP; sleep 10; echo alive > %s'
                  % (hup, alive))
        ws = self.connect(self.url(['sh', '-c', script], stdin=True,
                                   tty=True))
        time.sleep(1)
        ws.close()
        time.sleep(15)
        self.save('disconnect', [], {
            'no_tty_abrupt_close_stdin_closed': stdin_closed,
            'tty_close_frame_hung_up':
            self.run(['cat', hup]).strip() == b'hup',
            'tty_command_finished': self.run(['cat', alive]).strip()
            == b'alive'})

    def sizes(self):
        """Largest message the proxy sends, and the largest it accepts."""
        log = self.record(self.connect(self.url(
            ['head', '-c', str(16 * 2 ** 20), '/dev/zero'])), timeout=120)
        received = [m['len'] for m in log if m.get('channel') == 1]
        accepted = {}
        for size in (2 ** 16, 2 ** 20, 2 ** 22, 2 ** 24):
            ws = self.connect(self.url(['wc', '-c'], stdin=True))
            log = self.record(ws, [b'\x00' + bytes(size), b'\xff\x00'],
                              timeout=120)
            out = b''.join(base64.b64decode(m['data'])[1:] for m in log
                           if m.get('channel') == 1)
            accepted[size] = out.strip().decode('ascii', 'replace')
        self.save('sizes', [], {'largest_sent': max(received, default=0),
                                'sent_messages': len(received),
                                'stdin_size_to_wc_count': accepted})

    def subprotocols(self):
        """Does the proxy still serve the old console client's protocols?"""
        url = self.url(['sh', '-c', 'echo ran'])
        try:
            ws = self.connect(url, subprotocols=('binary', 'base64'))
            chosen = ws.subprotocol
            log = self.record(ws)
        except websocket.WebSocketException as e:
            chosen, log = None, [{'event': 'connect failed',
                                  'error': repr(e)}]
        self.save('subprotocols', log, {'chosen': chosen})

    def stdin_close(self):
        """Does [255, 0] close stdin?"""
        ws = self.connect(self.url(['cat'], stdin=True))
        log = self.record(ws, [b'\x00abc', b'\xff\x00'])
        self.save('stdin_close', log, {
            'messages': [m['len'] for m in log if m['dir'] == 'recv']})

    def resize(self):
        """Does channel 4 resize the TTY?"""
        ws = self.connect(self.url(['sh', '-c', 'sleep 1; stty size'],
                                   stdin=True, tty=True))
        log = self.record(ws, [b'\x04{"Width":100,"Height":40}\n'])
        out = b''.join(base64.b64decode(m['data'])[1:] for m in log
                       if m.get('channel') == 1)
        self.save('resize', log, {'stty_size': out.decode('utf-8',
                                                          'replace')})

    def ping(self):
        """Does the proxy answer pings?"""
        ws = self.connect(self.url(['sleep', '3']))
        ws.ping(b'spike')
        self.save('ping', self.record(ws), {})


def raw_request(url, upgrade=True, read_response=True):
    """Send one handshake by hand; return the response's status line.

    Without upgrade the request lacks the websocket headers, which a
    server must reject. Without read_response the socket is closed right
    after the request is sent.
    """
    parts = urllib.parse.urlsplit(url)
    secure = parts.scheme == 'wss'
    port = parts.port or (443 if secure else 80)
    sock = socket.create_connection((parts.hostname, port), timeout=10)
    if secure:
        sock = ssl.create_default_context().wrap_socket(
            sock, server_hostname=parts.hostname)
    path = parts.path + ('?' + parts.query if parts.query else '')
    lines = ['GET %s HTTP/1.1' % path, 'Host: %s' % parts.netloc]
    if upgrade:
        lines += ['Upgrade: websocket', 'Connection: Upgrade',
                  'Sec-WebSocket-Key: %s'
                  % base64.b64encode(os.urandom(16)).decode(),
                  'Sec-WebSocket-Version: 13',
                  'Sec-WebSocket-Protocol: %s' % V5]
    sock.sendall(('\r\n'.join(lines) + '\r\n\r\n').encode())
    response = None
    if read_response:
        response = sock.recv(4096).split(b'\r\n', 1)[0].decode(
            'latin-1')
    sock.close()
    return response


SCENARIOS = ['status', 'retry', 'start', 'disconnect', 'sizes',
             'subprotocols', 'stdin_close', 'resize', 'ping']


def main():
    parser = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    parser.add_argument('--cloud', required=True)
    parser.add_argument('--out', default='spike-out', type=pathlib.Path)
    parser.add_argument('--api-version', default='1.42')
    parser.add_argument('container')
    parser.add_argument('scenarios', nargs='*',
                        help='any of: %s (default: all)' % ' '.join(SCENARIOS))
    args = parser.parse_args()
    unknown = set(args.scenarios) - set(SCENARIOS)
    if unknown:
        parser.error('unknown scenarios: %s' % ' '.join(sorted(unknown)))
    conn = openstack.connect(cloud=args.cloud)
    zun = zun_client.Client(args.api_version, session=conn.session,
                            region_name=conn.config.region_name)
    args.out.mkdir(parents=True, exist_ok=True)
    spike = Spike(zun, args.container, args.out)
    for name in args.scenarios or SCENARIOS:
        getattr(spike, name)()
    (args.out / 'summary.json').write_text(
        json.dumps(spike.summary, indent=1))


if __name__ == '__main__':
    main()
