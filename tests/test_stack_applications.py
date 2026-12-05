"""Stack setup and application lifecycle through the public CLI."""
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

import pytest
import requests


@pytest.fixture
def launch(tmp_path):
    binary = os.environ.get('AWS_MOCK_BINARY')
    if not binary:
        pytest.skip('Set AWS_MOCK_BINARY to a combined CLI build')
    processes = []

    def start(*args, tls=False):
        command = [binary, *(['--tls'] if tls else []), 'stack', '--data-dir', str(tmp_path / 'state'),
                   '--service', 'aws=' + binary, *args]
        with (tmp_path / 'stack.log').open('a') as log:
            process = subprocess.Popen(command, stdout=log, stderr=log)
        processes.append(process)
        return process

    yield start
    for process in processes:
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill(); process.wait(timeout=5)
                pytest.fail((tmp_path / 'stack.log').read_text())


def wait_for(check, process, root):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if result := check():
            return result
        assert process.poll() is None, (root / 'stack.log').read_text()
        time.sleep(.05)
    raise AssertionError((root / 'stack.log').read_text())


def python(code, *args):
    return json.dumps([sys.executable, '-c', code, *map(str, args)])


@pytest.mark.parametrize('tls', [False, True])
def test_combined_aws_mocks_and_ordered_setup(launch, tmp_path, tls):
    fixtures = tmp_path / 'fixtures.json'
    fixtures.write_text(json.dumps([{'method': 'POST', 'path': '/billing', 'response': {'status': 200, 'json': {'ok': True}}}]))
    first = python("from pathlib import Path; import sys; Path(sys.argv[1]).write_text(sys.argv[2])",
                   '${data}/first', '${s3}')
    second = python("from pathlib import Path; import sys; assert Path(sys.argv[1]).read_text() == sys.argv[2]; Path(sys.argv[3]).touch()",
                    '${data}/first', '${s3}', '${data}/second')
    app = python("from pathlib import Path; import sys,time; assert Path(sys.argv[1]).exists(); Path(sys.argv[2]).touch(); time.sleep(60)",
                 '${data}/second', tmp_path / 'started')
    process = launch('--mocks', str(fixtures), '--setup', first, '--setup', second, '--application', app, tls=tls)
    wait_for(lambda: (tmp_path / 'started').exists(), process, tmp_path)
    endpoints = json.loads((tmp_path / 'state/endpoints.json').read_text())['services']
    assert endpoints['s3'].startswith('http://')
    assert (tmp_path / 'state/first').read_text() == (endpoints['s3'].replace('http:', 'https:') if tls else endpoints['s3'])
    if tls:
        ca = tmp_path / 'state/ca.pem'
        assert requests.get(endpoints['s3'].replace('http:', 'https:') + '/health', verify=str(ca), timeout=2).status_code == 200
    assert requests.post(endpoints['http'] + '/billing', timeout=2).json() == {'ok': True}
    process.terminate()
    assert process.wait(timeout=15) == 0
    assert not (tmp_path / 'state/endpoints.json').exists()
    for service in ('aws', 'http'):
        assert not (tmp_path / f'state/{service}/endpoint.json').exists()


def test_setup_failure_prevents_application(launch, tmp_path):
    process = launch('--setup', python('raise SystemExit(7)'), '--application',
                     python('from pathlib import Path; import sys; Path(sys.argv[1]).touch()', tmp_path / 'unexpected'))
    assert process.wait(timeout=15) != 0
    assert not (tmp_path / 'unexpected').exists()
    assert not (tmp_path / 'state/aws/endpoint.json').exists()


def running(pid):
    # Orphans can remain zombies until the host's PID 1 reaps them.
    try:
        return Path(f'/proc/{pid}/stat').read_text().split(') ', 1)[1][0] != 'Z'
    except FileNotFoundError:
        return False


@pytest.mark.skipif(sys.platform != 'linux', reason='Linux process inspection')
@pytest.mark.parametrize('mode', ['setup-success', 'setup-signal', 'application-exit'])
def test_process_groups_do_not_leak_descendants(launch, tmp_path, mode):
    child = "import signal,time; signal.signal(signal.SIGTERM,signal.SIG_IGN); time.sleep(120)"
    script = "import subprocess,sys,time; from pathlib import Path; p=subprocess.Popen([sys.executable,'-c',sys.argv[1]]); Path(sys.argv[2]).write_text(str(p.pid)); "
    script += 'time.sleep(120)' if mode == 'setup-signal' else 'raise SystemExit(0)'
    flag = '--application' if mode == 'application-exit' else '--setup'
    process = launch(flag, python(script, child, tmp_path / 'descendant'))
    wait_for(lambda: (tmp_path / 'descendant').exists(), process, tmp_path)
    pid = int((tmp_path / 'descendant').read_text())
    try:
        if mode == 'setup-signal':
            process.terminate()
        if mode != 'setup-success':
            assert process.wait(timeout=15) == (0 if mode == 'setup-signal' else 1)
        deadline = time.monotonic() + 5
        while running(pid) and time.monotonic() < deadline:
            time.sleep(.05)
        assert not running(pid)
    finally:
        if running(pid):
            os.kill(pid, signal.SIGKILL)


def test_application_drains_while_aws_is_available(launch, tmp_path):
    script = """
import signal,sys,time,urllib.request
from pathlib import Path

def stop(*args):
    assert urllib.request.urlopen(sys.argv[1]+'/health',timeout=2).status == 200
    Path(sys.argv[3]).touch()
    raise SystemExit(0)
signal.signal(signal.SIGTERM,stop)
Path(sys.argv[2]).touch()
while True: time.sleep(.1)
"""
    process = launch('--application', python(script, '${s3}', tmp_path / 'started', tmp_path / 'drained'))
    wait_for(lambda: (tmp_path / 'started').exists(), process, tmp_path)
    process.terminate()
    assert process.wait(timeout=15) == 0
    assert (tmp_path / 'drained').exists()


def test_duplicate_services_rejected(launch, tmp_path):
    process = launch('--service', 'aws=' + os.environ['AWS_MOCK_BINARY'])
    assert process.wait(timeout=5) != 0
    assert 'Duplicate service' in (tmp_path / 'stack.log').read_text()
