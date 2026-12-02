"""ECS container output reaches an independent CloudWatch Logs process."""
import hashlib
import json
import os
import sqlite3
import shutil
import subprocess
from pathlib import Path
import time

import pytest
from botocore.exceptions import ClientError

from test_discovered_logs import services, events, pending, until
from test_ecs import client
from test_ecs_logs import app, GROUP
from test_ecs_runtime import docker, wait, empty
from test_ecs_services import settled
from test_sns import client as aws_client
from test_logs_cli import cli

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1', reason='Requires Docker and the Python 3.11 image')


@pytest.fixture
def independent(services):
    target, endpoint, _ = services('logs')
    logs = aws_client(endpoint, 'logs')
    source, endpoint, database = services('ecs')
    api = client(endpoint)
    owner = hashlib.sha256(str(database.resolve()).encode()).hexdigest()
    api.create_cluster(clusterName='app')
    try:
        yield source, api, database, owner, target, logs
    finally:
        services.stop()
        ids = docker('ps', '-aq', '--filter', 'label=aws-emulated.ecs.owner=' + owner).split()
        if ids: docker('rm', '-fv', *ids)


def test_default_container_output_reaches_independent_logs(independent):
    _, api, database, owner, _, logs = independent
    app(api, 'import sys,time;print("independent-ecs-stdout",flush=True);print("independent-ecs-stderr",file=sys.stderr,flush=True);time.sleep(120)', automatic=True)
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    wait(api, arn, 'RUNNING')
    group = '/aws/ecs/app'
    until(lambda: any('independent-ecs-stdout' in e['message'] for e in events(logs, group)), timeout=5)
    until(lambda: any('independent-ecs-stderr' in e['message'] for e in events(logs, group)))
    assert 'independent-ecs-stdout' in cli(logs.meta.endpoint_url, 'logs', 'tail', group, '--since', '1h')
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='logs_groups'").fetchone()
    api.stop_task(cluster='app', task=arn)
    wait(api, arn, 'STOPPED'); empty(owner)
    until(lambda: pending(database) == 0)


def test_default_output_survives_outage_task_cleanup_and_discovery_removal(independent, services):
    source, api, database, owner, target, logs = independent
    target.terminate(); assert target.wait(timeout=20) == 0
    app(api, 'print("ecs-outage-before",flush=True);print("ecs-outage-final",flush=True)', automatic=True)
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    wait(api, arn, 'STOPPED'); empty(owner)
    assert pending(database) > 0
    source.kill(); source.wait(timeout=10)
    source, _, _ = services('ecs', discovery=False)
    services('logs')
    time.sleep(1.2)
    assert pending(database) > 0 and events(logs, '/aws/ecs/app') == []
    source.terminate(); assert source.wait(timeout=20) == 0
    services('ecs')
    until(lambda: pending(database) == 0)
    assert [e['message'].strip() for e in events(logs, '/aws/ecs/app')] == ['ecs-outage-before', 'ecs-outage-final']


def test_explicit_remote_destination_creation_flags_and_deleted_group(independent):
    _, api, database, owner, _, logs = independent
    app(api, options={})
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    stopped = wait(api, arn, 'STOPPED')
    assert stopped['stopCode'] == 'TaskFailedToStart' and 'awslogs' in stopped['stoppedReason']
    empty(owner)
    assert logs.describe_log_groups()['logGroups'] == []
    app(api, options={'awslogs-create-group':'true', 'awslogs-create-stream':'false'})
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    assert wait(api, arn, 'STOPPED')['stopCode'] == 'TaskFailedToStart'
    empty(owner)
    assert logs.describe_log_streams(logGroupName=GROUP)['logStreams'] == []
    app(api, 'import os,time;print("before-group-deletion",flush=True)\nwhile not os.path.exists("/continue"):time.sleep(.05)\nprint("after-group-deletion",flush=True)', options={'awslogs-create-group':'true'})
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    native = wait(api, arn, 'RUNNING')['containers'][0]['runtimeId']
    first = until(lambda: events(logs, GROUP))
    stream = first[0]['logStreamName']
    until(lambda: pending(database) == 0)
    logs.delete_log_group(logGroupName=GROUP)
    docker('exec', native, 'touch', '/continue')
    wait(api, arn, 'STOPPED'); empty(owner)
    until(lambda: pending(database) > 0)
    time.sleep(1.2)
    assert logs.describe_log_groups()['logGroups'] == []
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT DISTINCT recreate_destination FROM native_log_deliveries').fetchall() == [(0,)]
    logs.create_log_group(logGroupName=GROUP)
    logs.create_log_stream(logGroupName=GROUP, logStreamName=stream)
    until(lambda: pending(database) == 0)
    assert [e['message'].strip() for e in events(logs, GROUP)] == ['after-group-deletion']


def test_explicit_logs_preserve_account_and_destination_region(independent):
    _, base_api, database, owner, _, base_logs = independent
    api = client(base_api.meta.endpoint_url, account='111122223333', region='eu-west-1')
    logs = aws_client(base_logs.meta.endpoint_url, 'logs', account='111122223333', region='eu-central-1')
    api.create_cluster(clusterName='app')
    app(api, 'print("scoped-independent-ecs",flush=True)', options={'awslogs-create-group':'true', 'awslogs-region':'eu-central-1'})
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    wait(api, arn, 'STOPPED'); empty(owner)
    until(lambda: pending(database) == 0)
    output = events(logs, GROUP)
    assert [e['message'].strip() for e in output] == ['scoped-independent-ecs']
    assert output[0]['logStreamName'] == 'local/web/' + arn.rsplit('/', 1)[1]
    assert base_logs.describe_log_groups()['logGroups'] == []
    assert aws_client(base_logs.meta.endpoint_url, 'logs', account='111122223333', region='eu-west-1').describe_log_groups()['logGroups'] == []


def test_failed_checkpoint_survives_crash_and_disabled_discovery(independent, services):
    source, api, database, owner, _, logs = independent
    app(api, 'import os,time;print("before-failed-checkpoint",flush=True)\nwhile not os.path.exists("/continue"):time.sleep(.05)\nprint("after-failed-checkpoint",flush=True)', options={'awslogs-create-group':'true'})
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    native = wait(api, arn, 'RUNNING')['containers'][0]['runtimeId']
    first = until(lambda: events(logs, GROUP))
    until(lambda: pending(database) == 0)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_checkpoint BEFORE UPDATE OF cursors ON ecs_log_sources BEGIN SELECT RAISE(FAIL,'checkpoint failed'); END")
    docker('exec', native, 'touch', '/continue')
    wait(api, arn, 'STOPPED')
    until(lambda: 'checkpoint failed' in database.with_name('server.log').read_text())
    assert events(logs, GROUP) == first
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM native_log_deliveries').fetchone()[0] == 0
    source.kill(); source.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_checkpoint')
    source, _, _ = services('ecs', discovery=False)
    with pytest.raises(ClientError, match='logs module'):
        api.run_task(cluster='app', taskDefinition='app')
    until(lambda: 'ECS log delivery requires the logs module' in database.with_name('server.log').read_text())
    assert json.loads(docker('inspect', native))[0]['State']['Status'] == 'exited'
    source.terminate(); assert source.wait(timeout=20) == 0
    services('ecs'); empty(owner)
    until(lambda: pending(database) == 0)
    assert [e['message'].strip() for e in events(logs, GROUP)] == ['before-failed-checkpoint', 'after-failed-checkpoint']


@pytest.mark.parametrize('version', ['6.74.0', '5.100.0'])
def test_terraform_service_uses_independent_ecs_logs_metrics_and_sts(independent, services, tmp_path, version):
    source, api, database, owner, target, logs = independent
    identity, _, _ = services('sts')
    metric_process, metric_endpoint, metric_database = services('cloudwatch')
    cw = aws_client(metric_endpoint, 'cloudwatch')
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    work = tmp_path / 'terraform'; work.mkdir()
    fixture = Path('tests/terraform/standalone-ecs-logs/main.tf').read_text()
    (work / 'main.tf').write_text(fixture.replace('= 6.74.0', '= ' + version))
    shutil.copyfile('tests/terraform/provider-compatibility/' + version + '.lock.hcl', work / '.terraform.lock.hcl')
    env = {**os.environ, 'TF_VAR_discovery_file': str(tmp_path / 'endpoints.json'), 'TMPDIR': str(Path('.work').resolve()), 'CHECKPOINT_DISABLE': '1'}

    def run(*arguments):
        result = subprocess.run([terraform, *arguments], cwd=work, env=env, capture_output=True, text=True, timeout=240)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout

    def tasks():
        arns = api.list_tasks(cluster='local-service', serviceName='app')['taskArns']
        return api.describe_tasks(cluster='local-service', tasks=arns)['tasks']

    run('init', '-input=false', '-no-color', '-lockfile=readonly')
    run('apply', '-input=false', '-no-color', '-auto-approve')
    assert 'No changes' in run('plan', '-input=false', '-no-color', '-detailed-exitcode')
    # Provider 5.100 considers one deployment with matching task counts stable,
    # even while its rolloutState is IN_PROGRESS. Check actual health separately.
    settled(api, 'app', cluster='local-service')
    original, = tasks()
    assert original['healthStatus'] == 'HEALTHY'
    def alarm():
        return cw.describe_alarms(AlarmNames=['local-service-memory'])['MetricAlarms'][0]
    until(lambda: alarm()['StateValue']=='ALARM', timeout=100)
    from test_ecs_metrics import samples
    assert {row[1] for row in samples(metric_database)}=={'CPUUtilization','MemoryUtilization'}
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='cloudwatch_samples'").fetchone()
    group = '/ecs/local-service'
    until(lambda: any(e['message'].strip() == 'development' for e in events(logs, group)))
    output = json.loads(run('output', '-json'))
    for address, identifier in [('aws_ecs_cluster.app', 'local-service'), ('aws_ecs_task_definition.app', output['definition_arn']['value']), ('aws_ecs_service.app', 'local-service/app'), ('aws_cloudwatch_log_group.app', group), ('aws_cloudwatch_metric_alarm.memory', 'local-service-memory')]:
        run('state', 'rm', address)
        run('import', '-input=false', '-no-color', address, identifier)
    run('plan', '-input=false', '-no-color', '-out=import.plan')
    imported = json.loads(run('show', '-json', 'import.plan'))
    for resource in imported['resource_changes']:
        change = resource['change']
        if resource['address'] != 'aws_ecs_service.app':
            assert change['actions'] == ['no-op']
            continue
        assert change['actions'] == ['update']
        changed = {key for key in change['before'].keys() | change['after'].keys()
                   if change['before'].get(key) != change['after'].get(key)}
        assert changed == {'wait_for_steady_state', 'timeouts', 'task_definition'}
        assert change['after']['wait_for_steady_state'] is True
        assert change['after']['timeouts'] == {'create':'2m', 'update':'2m', 'delete':'2m'}
        assert change['after']['task_definition'] == output['definition_arn']['value']
    run('apply', '-input=false', '-no-color', 'import.plan')
    assert tasks()[0]['containers'][0]['runtimeId'] == original['containers'][0]['runtimeId']
    assert 'No changes' in run('plan', '-input=false', '-no-color', '-detailed-exitcode')
    (work / 'settings.auto.tfvars.json').write_text('{"environment":"updated","desired_count":2}')
    run('apply', '-input=false', '-no-color', '-auto-approve')
    assert 'No changes' in run('plan', '-input=false', '-no-color', '-detailed-exitcode')
    settled(api, 'app', cluster='local-service')
    deployed = tasks(); assert len(deployed) == 2
    until(lambda: sum(e['message'].strip() == 'updated' for e in events(logs, group)) == 2)
    for task in deployed:
        assert task['healthStatus'] == 'HEALTHY'
        assert docker('exec', task['containers'][0]['runtimeId'], 'python3', '-c', "import urllib.request;print(urllib.request.urlopen('http://127.0.0.1:8080').status)").strip() == '200'
    assert alarm()['Threshold']==1
    until(lambda: alarm()['StateValue']=='ALARM', timeout=100)
    native_ids = {task['containers'][0]['runtimeId'] for task in deployed}
    source.kill(); source.wait(timeout=10)
    for process in (target, identity, metric_process):
        process.terminate(); assert process.wait(timeout=20) == 0
    services('logs'); services('sts'); services('cloudwatch'); services('ecs')
    settled(api, 'app', cluster='local-service')
    assert {task['containers'][0]['runtimeId'] for task in tasks()} == native_ids
    assert 'No changes' in run('plan', '-input=false', '-no-color', '-detailed-exitcode')
    assert logs.list_tags_log_group(logGroupName=group)['tags'] == {'ManagedBy':'Terraform', 'Environment':'updated'}
    assert logs.describe_log_groups(logGroupNamePrefix=group)['logGroups'][0]['retentionInDays'] == 7
    until(lambda: pending(database) == 0)
    run('destroy', '-input=false', '-no-color', '-auto-approve')
    empty(owner)
    assert logs.describe_log_groups()['logGroups'] == []
    assert cw.describe_alarms()['MetricAlarms'] == []
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM ecs_metric_pending').fetchone()[0]==0
        assert db.execute('SELECT count(*) FROM ecs_metric_checkpoints').fetchone()[0]==0
    assert api.describe_clusters(clusters=['local-service'])['clusters'][0]['status'] == 'INACTIVE'
    assert api.list_task_definitions()['taskDefinitionArns'] == []


def test_missing_discovery_waits_for_explicit_precreated_stream(independent):
    from test_service_discovery import publish
    _, api, database, owner, _, logs = independent
    publish(database.parent.parent, {'ecs':api.meta.endpoint_url})
    app(api, 'print("precreated-independent-stream",flush=True)', options={'awslogs-create-stream':'false'})
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    until(lambda: 'ServiceDisabled' in database.with_name('server.log').read_text())
    assert api.describe_tasks(cluster='app', tasks=[arn])['tasks'][0]['lastStatus'] == 'PENDING'
    logs.create_log_group(logGroupName=GROUP)
    logs.create_log_stream(logGroupName=GROUP, logStreamName='local/web/' + arn.rsplit('/', 1)[1])
    publish(database.parent.parent, {'ecs':api.meta.endpoint_url, 'logs':logs.meta.endpoint_url})
    wait(api, arn, 'STOPPED'); empty(owner)
    until(lambda: pending(database) == 0)
    assert [e['message'].strip() for e in events(logs, GROUP)] == ['precreated-independent-stream']


def test_stop_during_remote_destination_setup_never_starts_container(independent):
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    import threading
    import requests
    from test_service_discovery import publish
    _, api, database, owner, _, logs = independent
    waiting = threading.Event(); release = threading.Event()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args): pass
        def do_POST(self):
            body = self.rfile.read(int(self.headers['content-length']))
            if self.headers.get('x-amz-target', '').endswith('.CreateLogStream'):
                waiting.set()
                if not release.wait(10): return
            with requests.Session() as http:
                http.trust_env = False
                response = http.post(logs.meta.endpoint_url, data=body,
                    headers={k:v for k,v in self.headers.items() if k.lower() != 'host'}, timeout=5)
            self.send_response(response.status_code)
            self.send_header('content-type', 'application/x-amz-json-1.0')
            self.send_header('content-length', str(len(response.content)))
            self.end_headers(); self.wfile.write(response.content)

    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True); thread.start()
    publish(database.parent.parent, {'ecs':api.meta.endpoint_url, 'logs':f'http://127.0.0.1:{server.server_port}'})
    try:
        app(api, 'print("must-not-execute",flush=True)', options={'awslogs-create-group':'true'})
        arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
        assert waiting.wait(10)
        started = time.monotonic()
        api.stop_task(cluster='app', task=arn)
        assert time.monotonic() - started < 3
        release.set()
        stopped = wait(api, arn, 'STOPPED'); empty(owner)
        assert 'startedAt' not in stopped
        assert events(logs, GROUP) == []
    finally:
        release.set(); server.shutdown(); server.server_close(); thread.join(timeout=5)
