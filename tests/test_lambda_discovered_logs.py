"""Lambda runtimes publish output to a separate CloudWatch Logs service."""
import base64
import json
import os
from pathlib import Path
import sqlite3
import shutil
import subprocess
import time

import pytest

from test_discovered_logs import services, events, pending, until
from test_lambda_native import native_create
from test_lambda_runtime import invoke, deployment, create, containers
from test_sns import client
from test_logs_cli import cli


def test_native_lambda_logs_reach_separate_service_without_docker(services):
    _, endpoint, _ = services('logs')
    logs = client(endpoint, 'logs')
    _, endpoint, database = services('lambda', '--docker', '/does-not-exist')
    api = client(endpoint, 'lambda')
    native_create(api, 'standalone-native', '''import sys
def handler(event, context):
 print('standalone-stdout', flush=True)
 print('standalone-stderr', file=sys.stderr, flush=True)
 return 'ok'
''')
    response, value = invoke(api, 'standalone-native', LogType='Tail')
    assert value == 'ok' and 'FunctionError' not in response
    assert 'standalone-stdout' in base64.b64decode(response['LogResult']).decode()
    group = '/aws/lambda/standalone-native'
    until(lambda: any('standalone-stdout' in e['message'] for e in events(logs, group)), timeout=5)
    until(lambda: any('standalone-stderr' in e['message'] for e in events(logs, group)))
    until(lambda: any('REPORT RequestId:' in e['message'] for e in events(logs, group)))
    assert 'standalone-stdout' in cli(logs.meta.endpoint_url, 'logs', 'tail', group, '--since', '1h')
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='logs_groups'").fetchone()
    api.delete_function(FunctionName='standalone-native')
    until(lambda: pending(database) == 0)


def test_remote_lambda_logs_survive_destination_outage_function_deletion_and_restart(services):
    target, endpoint, _ = services('logs')
    logs = client(endpoint, 'logs')
    source, endpoint, database = services('lambda', '--docker', '/does-not-exist')
    api = client(endpoint, 'lambda'); name = 'retained-function-output'; group = '/aws/lambda/' + name
    native_create(api, name, '''def handler(event, context):
 print(event['message'], flush=True)
 return 'ok'
''')
    invoke(api, name, {'message':'before-independent-outage'})
    first = until(lambda: [e for e in events(logs, group) if 'before-independent-outage' in e['message']])
    until(lambda: pending(database) == 0)
    target.terminate(); assert target.wait(timeout=20) == 0
    invoke(api, name, {'message':'queued-after-function-deletion'})
    api.delete_function(FunctionName=name)
    assert list(database.with_suffix('.lambda').iterdir()) == []
    assert pending(database) > 0
    source.kill(); source.wait(timeout=10)
    source, _, _ = services('lambda', '--docker', '/does-not-exist', discovery=False)
    services('logs')
    time.sleep(1.2)
    assert not any('queued-after-function-deletion' in e['message'] for e in events(logs, group))
    assert pending(database) > 0
    source.terminate(); assert source.wait(timeout=20) == 0
    services('lambda', '--docker', '/does-not-exist')
    assert len(until(lambda: [e for e in events(logs, group) if 'queued-after-function-deletion' in e['message']])) == 1
    until(lambda: pending(database) == 0)
    assert [e for e in events(logs, group) if 'before-independent-outage' in e['message']] == first


def test_native_source_checkpoint_failure_preserves_large_output_when_discovery_is_removed(services):
    _, endpoint, _ = services('logs')
    logs = client(endpoint, 'logs')
    source, endpoint, database = services('lambda', '--docker', '/does-not-exist')
    api = client(endpoint, 'lambda'); name = 'checkpoint-retention'; group = '/aws/lambda/' + name
    native_create(api, name, '''def handler(event, context):
 print('~' * (2 * 1024 * 1024 + 123) + '界' * 100000, flush=True)
 print('last-retained-native-record', flush=True)
 return 'ok'
''')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_checkpoint BEFORE UPDATE OF cursors ON lambda_native_log_sources BEGIN SELECT RAISE(FAIL,'source checkpoint failed'); END")
    assert invoke(api, name)[1] == 'ok'
    api.delete_function(FunctionName=name)
    directory, = list(database.with_suffix('.lambda').iterdir())
    assert (directory / 'output.log').stat().st_blocks * 512 >= 2 * 1024 * 1024
    assert not any('last-retained-native-record' in e['message'] for e in events(logs, group))
    source.kill(); source.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_checkpoint')
    source, _, _ = services('lambda', '--docker', '/does-not-exist', discovery=False)
    # Executing a new function while delivery is disabled must not remove the pending source.
    native_create(api, 'while-disconnected', 'def handler(event, context):\n return "available"')
    assert invoke(api, 'while-disconnected')[1] == 'available'
    api.delete_function(FunctionName='while-disconnected')
    assert directory.exists()
    source.terminate(); assert source.wait(timeout=20) == 0
    services('lambda', '--docker', '/does-not-exist')
    until(lambda: any('last-retained-native-record' in e['message'] for e in events(logs, group)))
    text = ''.join(e['message'] for e in events(logs, group))
    assert text.count('~') == 2 * 1024 * 1024 + 123 and text.count('界') == 100000
    assert '\ufffd' not in text and '\x00' not in text
    assert not directory.exists()
    until(lambda: pending(database) == 0)


@pytest.mark.parametrize('runtime,path,source', [
    ('python3.12','app.py','import logging\ndef handler(event,context):\n logging.info("scoped-hidden")\n logging.error("scoped-visible")\n return context.aws_request_id'),
    ('nodejs22.x','app.js','exports.handler=async(event,ctx)=>{ console.info("scoped-hidden"); console.error("scoped-visible"); return ctx.awsRequestId; };'),
])
def test_discovered_lambda_logs_preserve_scope_custom_groups_versions_and_log_levels(services, runtime, path, source):
    _, endpoint, _ = services('logs')
    logs = client(endpoint, 'logs', account='111122223333', region='eu-west-1')
    _, endpoint, _ = services('lambda', '--docker', '/does-not-exist')
    api = client(endpoint, 'lambda', account='111122223333', region='eu-west-1')
    api.create_function(FunctionName='scoped', Runtime=runtime, Handler='app.handler',
        Role='arn:aws:iam::111122223333:role/test', MemorySize=256, Timeout=3, Publish=True,
        Code={'ZipFile': deployment(source, path)},
        LoggingConfig={'LogGroup':'custom/independent','LogFormat':'JSON','ApplicationLogLevel':'ERROR','SystemLogLevel':'WARN'})
    response, request_id = invoke(api, 'scoped', Qualifier='1', LogType='Tail')
    assert 'FunctionError' not in response
    stored = until(lambda: events(logs, 'custom/independent'))
    assert len(stored) == 1
    record = json.loads(stored[0]['message'])
    assert record['message'] == 'scoped-visible' and record['requestId'] == request_id
    assert client(logs.meta.endpoint_url, 'logs').describe_log_groups()['logGroups'] == []
    assert client(logs.meta.endpoint_url, 'logs', account='111122223333').describe_log_groups()['logGroups'] == []
    api.update_function_configuration(FunctionName='scoped', LoggingConfig={'LogGroup':'custom/new','LogFormat':'JSON','ApplicationLogLevel':'ERROR','SystemLogLevel':'WARN'})
    invoke(api, 'scoped')
    until(lambda: events(logs, 'custom/new'))
    invoke(api, 'scoped', Qualifier='1')
    until(lambda: len(events(logs, 'custom/independent')) == 2)
    api.delete_function(FunctionName='scoped')


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1', reason='Requires Docker and the Python 3.11 Lambda image')
def test_container_logs_survive_failed_checkpoint_and_restart_without_discovery(services):
    target, endpoint, _ = services('logs')
    logs = client(endpoint, 'logs')
    arguments = ['--lambda-docker', '--lambda-runtime-host', os.environ.get('AWS_MOCK_LAMBDA_RUNTIME_HOST', '127.0.0.1')]
    source, endpoint, database = services('lambda', *arguments, bind='0.0.0.0')
    api = client(endpoint, 'lambda'); name = 'independent-container'; group = '/aws/lambda/' + name
    try:
        create(api, name, 'def handler(event, context):\n print(event["message"], flush=True)\n return "ok"')
        assert invoke(api, name, {'message':'before-container-outage'})[1] == 'ok'
        until(lambda: any('before-container-outage' in e['message'] for e in events(logs, group)))
        until(lambda: pending(database) == 0)
        target.terminate(); assert target.wait(timeout=20) == 0
        assert invoke(api, name, {'message':'queued-container-output'})[1] == 'ok'
        assert pending(database) > 0
        with sqlite3.connect(database) as db:
            db.execute("CREATE TRIGGER fail_checkpoint BEFORE UPDATE OF cursors ON lambda_log_sources BEGIN SELECT RAISE(FAIL,'source checkpoint failed'); END")
        assert invoke(api, name, {'message':'retained-container-output'})[1] == 'ok'
        source.kill(); source.wait(timeout=10)
        retained, = containers(database)
        with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_checkpoint')
        source, _, _ = services('lambda', *arguments, bind='0.0.0.0', discovery=False)
        create(api, 'while-disabled', 'def handler(event, context):\n return "available"')
        assert invoke(api, 'while-disabled')[1] == 'available'
        api.delete_function(FunctionName='while-disabled')
        assert containers(database) == [retained]
        state = json.loads(subprocess.check_output(['docker', 'inspect', retained]))[0]['State']
        assert state['Status'] == 'exited'
        source.terminate(); assert source.wait(timeout=20) == 0
        # Recover into the outbox even while the destination remains unavailable.
        services('lambda', *arguments, bind='0.0.0.0')
        assert containers(database) == []
        api.delete_function(FunctionName=name)
        assert pending(database) > 0
        services('logs')
        for text in ['queued-container-output', 'retained-container-output']:
            assert len(until(lambda: [e for e in events(logs, group) if text in e['message']])) == 1
        until(lambda: pending(database) == 0)
    finally:
        remaining = containers(database)
        if remaining: subprocess.run(['docker', 'rm', '-f', *remaining], check=True, capture_output=True)


@pytest.mark.parametrize('version', ['6.74.0', '5.100.0'])
def test_terraform_independent_lambda_logs(services, tmp_path, version):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    identity_owner, iam_endpoint, _ = services('iam')
    credential_owner, sts_endpoint, sts_database = services('sts')
    iam = client(iam_endpoint, 'iam')
    target, endpoint, _ = services('logs')
    logs = client(endpoint, 'logs')
    source, endpoint, database = services('lambda', '--docker', '/does-not-exist')
    api = client(endpoint, 'lambda'); name = 'standalone-function'; group = '/local/standalone-function'
    work = tmp_path / 'terraform'; work.mkdir()
    fixture = Path('tests/terraform/standalone-lambda-logs/main.tf').read_text()
    (work / 'main.tf').write_text(fixture.replace('= 6.74.0', '= ' + version))
    shutil.copyfile('tests/terraform/provider-compatibility/' + version + '.lock.hcl', work / '.terraform.lock.hcl')
    (work / 'function.zip').write_bytes(deployment('import boto3, logging, os\ndef handler(event, context):\n logging.warning("independent-warning")\n logging.error("independent-error")\n return {"greeting":os.environ["GREETING"],"identity":boto3.client("sts").get_caller_identity(),"key":os.environ["AWS_ACCESS_KEY_ID"]}'))
    env = {**os.environ, 'TF_VAR_discovery_file': str(tmp_path / 'endpoints.json'), 'TMPDIR': str(Path('.work').resolve()), 'CHECKPOINT_DISABLE': '1'}

    def run(*arguments):
        result = subprocess.run([terraform, *arguments], cwd=work, env=env, capture_output=True, text=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout

    run('init', '-input=false', '-no-color', '-lockfile=readonly')
    run('apply', '-input=false', '-no-color', '-auto-approve')
    assert 'No changes' in run('plan', '-input=false', '-no-color', '-detailed-exitcode')
    versions = api.list_versions_by_function(FunctionName=name)['Versions']
    published = next(v['Version'] for v in versions if v['Version'] != '$LATEST')
    first = invoke(api, name, Qualifier=published)[1]
    role = iam.get_role(RoleName='standalone-function-role')['Role']
    assert first['greeting'] == 'development' and first['key'].startswith('ASIA')
    assert first['identity']['UserId'] == role['RoleId']+':'+name
    until(lambda: any('independent-warning' in e['message'] for e in events(logs, group)))
    until(lambda: any('independent-error' in e['message'] for e in events(logs, group)))
    until(lambda: pending(database) == 0)
    original = events(logs, group)
    for address, identifier in [('aws_lambda_function.app', name), ('aws_cloudwatch_log_group.app', group), ('aws_iam_role.app', 'standalone-function-role')]:
        run('state', 'rm', address)
        run('import', '-input=false', '-no-color', address, identifier)
    run('plan', '-input=false', '-no-color', '-out=import.plan')
    imported = json.loads(run('show', '-json', 'import.plan'))
    for resource in imported['resource_changes']:
        change = resource['change']
        if resource['address'] in ['aws_cloudwatch_log_group.app', 'aws_iam_role.app']:
            assert change['actions'] == ['no-op']
            continue
        assert resource['address'] == 'aws_lambda_function.app'
        assert change['actions'] == ['update']
        unknown = change.get('after_unknown', {})
        changed = {key for key in change['before'].keys() | change['after'].keys()
                   if unknown.get(key) is not True and change['before'].get(key) != change['after'].get(key)}
        # Import cannot recover local deployment settings from AWS; restoring them
        # uploads the same ZIP and retains all previously published versions.
        assert changed == {'filename', 'source_code_hash', 'publish'}
        assert change['after']['filename'] == 'function.zip' and change['after']['publish'] is True
    run('apply', '-input=false', '-no-color', 'import.plan')
    assert 'No changes' in run('plan', '-input=false', '-no-color', '-detailed-exitcode')
    (work / 'settings.auto.tfvars.json').write_text('{"environment":"updated","application_level":"ERROR"}')
    run('apply', '-input=false', '-no-color', '-auto-approve')
    assert 'No changes' in run('plan', '-input=false', '-no-color', '-detailed-exitcode')
    source.kill(); source.wait(timeout=10)
    target.terminate(); assert target.wait(timeout=20) == 0
    for owner in [identity_owner,credential_owner]: owner.kill();owner.wait(timeout=10)
    services('iam');services('sts');services('logs'); services('lambda', '--docker', '/does-not-exist')
    assert events(logs, group) == original
    assert 'No changes' in run('plan', '-input=false', '-no-color', '-detailed-exitcode')
    updated = invoke(api, name)[1]
    assert updated['greeting'] == 'updated' and updated['key'] != first['key']
    assert updated['identity']['UserId'] == first['identity']['UserId']
    until(lambda: any('independent-error' in e['message'] and '[$LATEST]' in e['logStreamName'] for e in events(logs, group)))
    assert not any('independent-warning' in e['message'] and '[$LATEST]' in e['logStreamName'] for e in events(logs, group))
    assert api.get_function_configuration(FunctionName=name, Qualifier=published)['LoggingConfig']['ApplicationLogLevel'] == 'WARN'
    assert logs.describe_log_groups(logGroupNamePrefix=group)['logGroups'][0]['retentionInDays'] == 7
    assert logs.list_tags_log_group(logGroupName=group)['tags'] == {'Environment':'local', 'Team':'updated'}
    until(lambda: pending(database) == 0)
    run('destroy', '-input=false', '-no-color', '-auto-approve')
    until(lambda: pending(database) == 0)
    assert api.list_functions()['Functions'] == []
    assert logs.describe_log_groups()['logGroups'] == []
    def revoked():
        with sqlite3.connect(sts_database) as db:
            return db.execute("SELECT count(*) FROM local_credentials WHERE json_extract(document,'$.LambdaRuntimeId') IS NOT NULL AND json_extract(document,'$.Status')='Active'").fetchone()[0] == 0
    until(revoked)
    assert iam.list_roles()['Roles'] == []


@pytest.mark.parametrize('column,baseline', [
    ('recreate_destination', 'AWS_MOCK_LAMBDA_PRE_OUTBOX_BINARY'),
    ('create_stream', 'AWS_MOCK_LAMBDA_PRE_STREAM_BINARY'),
])
def test_pre_destination_policy_outbox_upgrade_preserves_pending_logs(services, monkeypatch, column, baseline):
    old = os.environ.get(baseline)
    current = os.environ.get('AWS_MOCK_LAMBDA_BINARY')
    if not old or not current: pytest.skip('Set old and current standalone Lambda binaries for outbox upgrade')
    monkeypatch.setenv('AWS_MOCK_LAMBDA_BINARY', old)
    source, endpoint, database = services('lambda', '--docker', '/does-not-exist')
    api = client(endpoint, 'lambda')
    native_create(api, 'outbox-upgrade', 'def handler(event,context):\n print("retained-old-queue",flush=True)\n return "ok"')
    assert invoke(api, 'outbox-upgrade')[1] == 'ok'
    api.delete_function(FunctionName='outbox-upgrade')
    source.terminate(); assert source.wait(timeout=20) == 0
    with sqlite3.connect(database) as db:
        assert column not in [row[1] for row in db.execute('PRAGMA table_info(native_log_deliveries)')]
        before = db.execute('SELECT id,events FROM native_log_deliveries ORDER BY id').fetchall()
        assert before
    monkeypatch.setenv('AWS_MOCK_LAMBDA_BINARY', current)
    services('lambda', '--docker', '/does-not-exist')
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT id,events FROM native_log_deliveries ORDER BY id').fetchall() == before
        assert db.execute('SELECT DISTINCT recreate_destination,create_stream FROM native_log_deliveries').fetchall() == [(1,0)]
    _, endpoint, _ = services('logs')
    logs = client(endpoint, 'logs')
    until(lambda: pending(database) == 0)
    assert len([e for e in events(logs, '/aws/lambda/outbox-upgrade') if 'retained-old-queue' in e['message']]) == 1
