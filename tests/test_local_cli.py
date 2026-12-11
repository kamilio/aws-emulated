"""Reusable local commands: scoped ECS drain, errors, endpoints and prerequisite diagnostics."""
import http.server
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import threading

import pytest


@pytest.fixture
def cli():
    binary = os.environ.get('AWS_MOCK_BINARY')
    if not binary:
        pytest.skip('Set AWS_MOCK_BINARY to a combined CLI build')
    def run(*args, **kwargs):
        return subprocess.run([binary, *args], capture_output=True, text=True, timeout=20, **kwargs)
    return run


@pytest.fixture
def ecs_api():
    # A protected task stays running after scale-to-zero until explicitly stopped.
    # An unrelated service is deliberately present and must never be touched.
    tasks = {f'job-{i}': 'RUNNING' for i in range(105)}
    tasks['unrelated'] = 'RUNNING'
    updates, stopped, pages, batches = [], [], [], []
    state = {'count': 0, 'health': 503, 'fail': False}
    class API(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args): pass
        def do_GET(self):
            self.send_response(state['health']); self.end_headers()
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers['content-length'])))
            action = self.headers['x-amz-target'].split('.')[-1]
            if action == 'ListServices':
                result = {'serviceArns': ['job']}
            elif action == 'DescribeServices':
                if state['fail']:
                    result = {'services': [], 'failures': [{'arn': 'job', 'reason': 'MISSING'}]}
                else:
                    result = {'services': [{'serviceName': name, 'runningCount': state['count']} for name in body['services']]}
            elif action == 'UpdateService':
                updates.append(body)
                state['count'] = body['desiredCount']
                result = {'service': body}
            elif action == 'ListTasks':
                assert body.get('serviceName') in (None, 'job')
                pages.append(body.get('nextToken'))
                selected = list(tasks) if 'serviceName' not in body else [t for t in tasks if t != 'unrelated']
                selected = [t for t in selected if (tasks[t] != 'RUNNING') == (body.get('desiredStatus') == 'STOPPED')]
                result = {'taskArns': selected[100:]} if body.get('nextToken') else {'taskArns': selected[:100]}
                if len(selected) > 100 and not body.get('nextToken'): result['nextToken'] = 'page2'
            elif action == 'StopTask':
                stopped.append(body['task']); tasks[body['task']] = 'STOPPED'; result = {}
                if state.pop('launch_during_stop', False): tasks['late-job'] = 'RUNNING'
            elif action == 'DescribeTasks':
                batches.append(len(body['tasks']))
                result = {'tasks': [{'taskArn': arn, 'lastStatus': tasks[arn]} for arn in body['tasks']]}
            else:
                raise AssertionError(action)
            self.send_response(200); self.end_headers(); self.wfile.write(json.dumps(result).encode())
    server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), API)
    thread = threading.Thread(target=server.serve_forever); thread.start()
    yield f'http://127.0.0.1:{server.server_port}', state, tasks, updates, stopped, pages, batches
    server.shutdown(); thread.join(); server.server_close()


def test_ecs_start_waits_for_health_and_reports_timeout(cli, ecs_api):
    endpoint, state, _, updates, *_ = ecs_api
    result = cli('ecs', '--endpoint', endpoint, 'start', '--cluster', 'test', '--service', 'job', '--ready-url', endpoint, '--timeout', '1')
    assert result.returncode != 0 and 'did not become ready' in result.stderr
    state['health'] = 200
    result = cli('ecs', '--endpoint', endpoint, 'start', '--cluster', 'test', '--service', 'job', '--ready-url', endpoint, '--count', '2')
    assert result.returncode == 0, result.stderr
    assert updates[-1]['desiredCount'] == 2


def test_ecs_stop_drains_protected_tasks_with_pagination_and_service_scope(cli, ecs_api):
    endpoint, _, tasks, updates, stopped, pages, batches = ecs_api
    result = cli('ecs', '--endpoint', endpoint, 'stop', '--cluster', 'test', '--service', 'job')
    assert result.returncode == 0, result.stderr
    assert updates == [{'cluster': 'test', 'service': 'job', 'desiredCount': 0}]
    assert len(stopped) == 105 and len(set(stopped)) == 105
    assert tasks['unrelated'] == 'RUNNING'
    assert pages.count('page2') >= 2
    assert max(batches) == 100 and 5 in batches


def test_missing_service_fails_before_scaling(cli, ecs_api):
    endpoint, state, _, updates, *_ = ecs_api
    state['fail'] = True
    result = cli('ecs', '--endpoint', endpoint, 'start', '--cluster', 'test', '--service', 'missing')
    assert result.returncode != 0 and 'MISSING' in result.stderr
    assert updates == []


def test_endpoint_registration_uses_selected_account_and_validates_target(cli, emulator):
    _, endpoint, database = emulator()
    service = 'com.amazonaws.vpce.eu-west-1.vpce-svc-0123456789abcdef0'
    args = ['endpoint', '--endpoint', endpoint, '--account', '123456789012', '--region', 'eu-west-1',
            'register', '--service-name', service, '--port', '80', '--target']
    result = cli(*args, '127.0.0.1:9000')
    assert result.returncode == 0, result.stderr
    with sqlite3.connect(database) as connection:
        row = connection.execute("select account,region,attributes from ec2_resources where kind='vpc-endpoint-service'").fetchone()
    assert row[:2] == ('123456789012', 'eu-west-1')
    assert json.loads(row[2])['mockTarget'] == '127.0.0.1:9000'
    result = cli(*args, '192.0.2.1:9000')
    assert result.returncode != 0 and 'loopback' in result.stderr
    result = cli('endpoint', '--endpoint', endpoint, 'resolve', 'http://unknown.example')
    assert result.returncode != 0 and 'Unknown local endpoint' in result.stderr


def test_local_commands_reject_upstream_endpoints(cli):
    result = cli('endpoint', '--endpoint', 'https://ecs.us-east-1.amazonaws.com', 'resolve', 'http://example.com')
    assert result.returncode != 0 and 'loopback' in result.stderr


def test_doctor_collects_missing_dependencies_without_installing(cli, tmp_path):
    missing = tmp_path / 'missing'
    result = cli('--postgres-bin', str(missing), '--cache-runtime', str(missing / 'valkey'),
                 'doctor', 'postgres', 'valkey')
    assert result.returncode != 0
    for name in ('postgres', 'initdb', 'pg_ctl', 'psql', 'pg_dump', 'pg_restore', 'valkey'):
        assert str(missing / name) in result.stderr
    assert 'Install PostgreSQL' in result.stderr and 'Install the Valkey version' in result.stderr
    assert not missing.exists()


def test_service_endpoint_environment_and_explicit_override(cli, ecs_api, monkeypatch):
    endpoint, state, *_ = ecs_api
    monkeypatch.setenv('AWS_ENDPOINT_URL', 'http://127.0.0.1:1')
    monkeypatch.setenv('AWS_ENDPOINT_URL_ECS', endpoint)
    result = cli('ecs', 'start', '--cluster', 'test', '--service', 'job')
    assert result.returncode == 0, result.stderr
    monkeypatch.setenv('AWS_ENDPOINT_URL_ECS', 'http://127.0.0.1:1')
    result = cli('ecs', '--endpoint', endpoint, 'stop', '--cluster', 'test', '--service', 'job')
    assert result.returncode == 0, result.stderr


def test_cluster_stop_includes_standalone_bootstrap_tasks(cli, ecs_api):
    endpoint, _, tasks, updates, stopped, _, _ = ecs_api
    result = cli('ecs', '--endpoint', endpoint, 'stop', '--cluster', 'test', '--all')
    assert result.returncode == 0, result.stderr
    assert len(stopped) == len(tasks) == 106
    assert all(status == 'STOPPED' for status in tasks.values())
    assert updates == [{'cluster': 'test', 'service': 'job', 'desiredCount': 0}]
    result = cli('ecs', '--endpoint', endpoint, 'stop', '--cluster', 'test', '--all', '--service', 'job')
    assert result.returncode != 0


def test_stop_waits_for_already_draining_tasks_but_skips_finished_history(cli, ecs_api):
    endpoint, _, tasks, _, stopped, *_ = ecs_api
    tasks['job-0'] = 'STOPPING'
    tasks['job-1'] = 'STOPPED'
    result = cli('ecs', '--endpoint', endpoint, 'stop', '--cluster', 'test', '--service', 'job')
    assert result.returncode == 0, result.stderr
    assert 'job-0' in stopped and 'job-1' not in stopped
    assert tasks['unrelated'] == 'RUNNING'


def test_stop_also_drains_tasks_launched_during_shutdown(cli, ecs_api):
    endpoint, state, tasks, _, stopped, *_ = ecs_api
    state['launch_during_stop'] = True
    result = cli('ecs', '--endpoint', endpoint, 'stop', '--cluster', 'test', '--all')
    assert result.returncode == 0, result.stderr
    assert 'late-job' in stopped
    assert all(status == 'STOPPED' for status in tasks.values())
