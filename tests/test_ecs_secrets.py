import json
import os
import sqlite3

import pytest
from botocore.exceptions import ClientError

from test_ecs import client, definition, start
from test_ecs_runtime import IMAGE, docker, empty, runtime, wait
from test_ecs_logs import failure
from test_ssm import client as service

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1', reason='Requires Docker and the Python 3.11 image')


def container(references, **kwargs):
    return dict({'name': 'app', 'image': IMAGE, 'entryPoint': ['python3', '-c'], 'command': ['import time;time.sleep(120)'], 'memory': 64, 'secrets': [{'name': key, 'valueFrom': value} for key, value in references.items()]}, **kwargs)


def environment(task, keys):
    native = task['containers'][0]['runtimeId']
    return json.loads(docker('exec', native, 'python3', '-c', 'import os,json;print(json.dumps({k:os.getenv(k) for k in ' + repr(keys) + '}))'))


def test_secrets_selectors_parameters_rotation_precedence_and_restart(runtime, emulator):
    process, endpoint, database, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    secrets, ssm, kms = [service(endpoint, kind) for kind in ['secretsmanager', 'ssm', 'kms']]
    key = kms.create_key()['KeyMetadata']['Arn']
    initial = {'password': 'private-first-界\nline=2', 'number': 10000000, 'small': .00001, 'null': None, 'object': {'x': True, 'a': ['value', 2]}, 'blank': ''}
    raw = json.dumps(initial, ensure_ascii=False)
    created = secrets.create_secret(Name='task-config', SecretString=raw, KmsKeyId=key)
    arn = created['ARN']
    latest = secrets.put_secret_value(SecretId=arn, SecretString=json.dumps(dict(initial, password='private-current')))
    ssm.put_parameter(Name='/app/password', Type='SecureString', Value='parameter-first', KeyId=key)
    ssm.label_parameter_version(Name='/app/password', ParameterVersion=1, Labels=['stable'])
    ssm.put_parameter(Name='/app/password', Type='SecureString', Value='parameter-current', KeyId=key, Overwrite=True)
    parameter = ssm.get_parameter(Name='/app/password')['Parameter']['ARN']
    remote = service(endpoint, 'secretsmanager', region='eu-west-1').create_secret(Name='remote', SecretString='remote-value')['ARN']
    remote_ssm = service(endpoint, 'ssm', region='eu-west-1')
    remote_ssm.put_parameter(Name='/remote/config', Type='String', Value='remote-parameter')
    remote_parameter = remote_ssm.get_parameter(Name='/remote/config')['Parameter']['ARN']
    references = {'REMOTE_PARAMETER': remote_parameter, 'WHOLE': arn, 'PASSWORD': arn + ':password::', 'PREVIOUS': arn + ':password:AWSPREVIOUS:', 'PINNED': arn + ':password::' + created['VersionId'], 'BOTH': arn + ':password:AWSCURRENT:' + latest['VersionId'], 'NUMBER': arn + ':number::', 'SMALL': arn + ':small::', 'NULL': arn + ':null::', 'OBJECT': arn + ':object::', 'BLANK': arn + ':blank::', 'PARAMETER': '/app/password', 'LABEL': parameter + ':stable', 'VERSION': '/app/password:1', 'REMOTE': remote}
    references.update({'SSM_CURRENT':'/aws/reference/secretsmanager/task-config','SSM_PINNED':'/aws/reference/secretsmanager/task-config:'+created['VersionId']})
    value = container(references, environment=[{'name': 'PASSWORD', 'value': 'ordinary'}, {'name': 'UNCHANGED', 'value': 'ordinary'}])
    definition(api, containerDefinitions=[value])
    request = dict(cluster='app', taskDefinition='app', overrides={'containerOverrides': [{'name': 'app', 'environment': [{'name': 'PASSWORD', 'value': 'override'}, {'name': 'UNCHANGED', 'value': 'override'}]}]})
    task = api.run_task(**request)['tasks'][0]; task = wait(api, task['taskArn'], 'RUNNING')
    keys = list(references) + ['UNCHANGED']
    actual = environment(task, keys)
    expected = {'REMOTE_PARAMETER': 'remote-parameter', 'WHOLE': json.dumps(dict(initial, password='private-current')), 'PASSWORD': 'private-current', 'PREVIOUS': initial['password'], 'PINNED': initial['password'], 'BOTH': 'private-current', 'NUMBER': '1e+07', 'SMALL': '1e-05', 'NULL': '<nil>', 'OBJECT': 'map[a:[value 2] x:true]', 'BLANK': '', 'PARAMETER': 'parameter-current', 'LABEL': 'parameter-first', 'VERSION': 'parameter-first', 'REMOTE': 'remote-value', 'UNCHANGED': 'override'}
    expected.update({'SSM_CURRENT':json.dumps(dict(initial,password='private-current')),'SSM_PINNED':raw})
    assert actual == expected
    secrets.put_secret_value(SecretId=arn, SecretString=json.dumps(dict(initial, password='private-rotated')))
    ssm.put_parameter(Name='/app/password', Type='SecureString', Value='parameter-rotated', KeyId=key, Overwrite=True)
    assert environment(task, keys) == expected
    process.kill(); process.wait(timeout=15); start(emulator)
    restored = wait(api, task['taskArn'], 'RUNNING')
    assert restored['containers'][0]['runtimeId'] == task['containers'][0]['runtimeId']
    assert environment(restored, keys) == expected
    # Pinning both a version and stage now conflicts, as in GetSecretValue.
    second = api.run_task(**request)['tasks'][0]['taskArn']
    stopped = wait(api, second, 'STOPPED')
    assert stopped['stopCode'] == 'TaskFailedToStart'
    del references['BOTH']
    definition(api, containerDefinitions=[container(references)])
    fresh = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    fresh_task = wait(api, fresh, 'RUNNING')
    assert environment(fresh_task,['SSM_CURRENT','SSM_PINNED'])=={'SSM_CURRENT':json.dumps(dict(initial,password='private-rotated')),'SSM_PINNED':raw}
    values = environment(fresh_task, ['PASSWORD', 'PARAMETER', 'PINNED', 'PREVIOUS'])
    assert values == {'PASSWORD': 'private-rotated', 'PARAMETER': 'parameter-rotated', 'PINNED': initial['password'], 'PREVIOUS': 'private-current'}
    with sqlite3.connect(database) as db:
        stored = str(db.execute('SELECT document,internal FROM ecs_tasks').fetchall())
    for private in ['private-first', 'private-current', 'private-rotated', 'parameter-current', 'parameter-rotated']:
        assert private not in stored and private not in database.with_name('server.log').read_text()
    for task_arn in [task['taskArn'], fresh]: api.stop_task(cluster='app', task=task_arn); wait(api, task_arn, 'STOPPED')
    empty(owner)


@pytest.mark.parametrize('case', ['missing', 'wrong-account', 'wrong-partition', 'malformed', 'json-key', 'not-json', 'binary', 'nul', 'disabled-key'])
def test_unreadable_secrets_fail_before_any_application_starts(runtime, case):
    _, endpoint, database, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    sm, kms = service(endpoint, 'secretsmanager'), service(endpoint, 'kms')
    key = kms.create_key()['KeyMetadata']['Arn']
    value = 'private-sensitive-value'
    args = {'Name': 'app-secret', 'KmsKeyId': key, 'SecretString': value}
    if case == 'binary': args.pop('SecretString'); args['SecretBinary'] = b'private-sensitive-value'
    if case == 'nul': args['SecretString'] += '\0'
    arn = sm.create_secret(**args)['ARN']
    if case == 'missing': reference = '/missing-parameter'
    elif case == 'wrong-account': reference = arn.replace(':000000000000:', ':111111111111:')
    elif case == 'wrong-partition': reference = arn.replace('arn:aws:', 'arn:aws-cn:')
    elif case == 'malformed': reference = arn + ':password'
    elif case == 'json-key':
        sm.put_secret_value(SecretId=arn, SecretString=json.dumps({'password': value})); reference = arn + ':missing::'
    elif case == 'not-json': reference = arn + ':password::'
    else: reference = arn
    if case == 'disabled-key': kms.disable_key(KeyId=key)
    definition(api, containerDefinitions=[container({}, name='first'), container({'PRIVATE': reference}, name='second')])
    task_arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    task = wait(api, task_arn, 'STOPPED'); empty(owner)
    assert task['stopCode'] == 'TaskFailedToStart'
    assert task['stoppedReason'].startswith('ResourceInitializationError:')
    assert 'startedAt' not in task
    assert all('runtimeId' not in c for c in task['containers'])
    assert value not in str(task) and value not in database.with_name('server.log').read_text()


def test_invalid_secret_shapes_do_not_allocate_definition_revisions(runtime):
    _, endpoint, _, owner = runtime
    api = client(endpoint)
    for values in [[{'name': 'bad=value', 'valueFrom': '/name'}], [{'name': 'valid', 'valueFrom': ''}], [{'name': '', 'valueFrom': '/name'}]]:
        with pytest.raises(ClientError): definition(api, containerDefinitions=[container({}, secrets=values)])
    assert definition(api, containerDefinitions=[container({})])['revision'] == 1
    empty(owner)


def test_created_container_recovery_keeps_values_without_secret_modules(runtime, emulator):
    binary = os.environ.get('AWS_MOCK_ECS_ONLY_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_ECS_ONLY_BINARY to check module recovery')
    process, endpoint, database, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    sm = service(endpoint, 'secretsmanager')
    secret = sm.create_secret(Name='app-secret', SecretString='original-private')['ARN']
    definition(api, containerDefinitions=[container({'PRIVATE': secret})])
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_running BEFORE UPDATE OF document ON ecs_tasks WHEN json_extract(NEW.document,'$.lastStatus')='RUNNING' BEGIN SELECT RAISE(FAIL,'injected completion failure'); END")
    task_arn = api.run_task(cluster='app', taskDefinition='app', clientToken='adopt')['tasks'][0]['taskArn']
    failure(database, 'injected completion failure')
    native = docker('ps', '-q', '--filter', 'label=aws-emulated.ecs.owner=' + owner).strip()
    assert native
    sm.delete_secret(SecretId=secret, ForceDeleteWithoutRecovery=True)
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_running')
    process, _, _ = emulator(executable=binary)
    task = wait(api, task_arn, 'RUNNING')
    assert task['containers'][0]['runtimeId'].startswith(native)
    assert environment(task, ['PRIVATE']) == {'PRIVATE': 'original-private'}
    assert api.run_task(cluster='app', taskDefinition='app', clientToken='adopt')['tasks'][0]['taskArn'] == task_arn
    with pytest.raises(ClientError, match='secretsmanager module'): api.run_task(cluster='app', taskDefinition='app')
    api.stop_task(cluster='app', task=task_arn); wait(api, task_arn, 'STOPPED')
    # Removing Logs retains containers until their remaining output can be captured.
    assert docker('ps', '-aq', '--filter', 'label=aws-emulated.ecs.owner=' + owner).strip()
    process.kill(); process.wait(timeout=15); start(emulator)
    empty(owner)


@pytest.mark.parametrize('reference_kind',['direct','ssm'])
def test_pending_task_waits_for_secret_module_then_recovers(runtime, emulator, reference_kind):
    variable = 'AWS_MOCK_ECS_SSM_BINARY' if reference_kind=='ssm' else 'AWS_MOCK_ECS_ONLY_BINARY'
    binary = os.environ.get(variable)
    if not binary: pytest.skip(f'Set {variable} to check module recovery')
    process, endpoint, database, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    sm = service(endpoint, 'secretsmanager')
    secret = sm.create_secret(Name='app-secret', SecretString='startup-private')['ARN']
    if reference_kind=='ssm':secret='/aws/reference/secretsmanager/app-secret'
    definition(api, containerDefinitions=[container({'PRIVATE': secret})])
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_secret BEFORE UPDATE ON secrets BEGIN SELECT RAISE(FAIL,'injected store failure'); END")
    task_arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    failure(database, 'ECS secret store read failed')
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_secret')
    process, _, _ = emulator(executable=binary)
    failure(database, 'TaskSecretModuleUnavailable')
    assert api.describe_tasks(cluster='app', tasks=[task_arn])['tasks'][0]['lastStatus'] == 'PENDING'
    empty(owner)
    process.kill(); process.wait(timeout=15); start(emulator)
    task = wait(api, task_arn, 'RUNNING')
    assert environment(task, ['PRIVATE']) == {'PRIVATE': 'startup-private'}
    api.stop_task(cluster='app', task=task_arn); wait(api, task_arn, 'STOPPED'); empty(owner)


def test_docker_creation_errors_do_not_publish_secret_values(runtime, emulator, tmp_path):
    import sys
    import shutil
    process, endpoint, database, owner = runtime
    process.kill(); process.wait(timeout=15)
    wrapper = tmp_path / 'docker-failing'
    executable = shutil.which('docker')
    wrapper.write_text(f'''#!{sys.executable}
import os,sys
if sys.argv[1:]==['system','dial-stdio']:
 print('private-sensitive-value',file=sys.stderr)
 raise SystemExit(1)
os.execv({executable!r},[{executable!r},*sys.argv[1:]])
''')
    wrapper.chmod(0o700)
    emulator('--docker', str(wrapper), executable=os.environ.get('AWS_MOCK_ECS_BINARY'))
    api = client(endpoint); api.create_cluster(clusterName='app')
    arn = service(endpoint, 'secretsmanager').create_secret(Name='secret', SecretString='private-sensitive-value')['ARN']
    definition(api, containerDefinitions=[container({'PRIVATE': arn})])
    task_arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    task = wait(api, task_arn, 'STOPPED'); empty(owner)
    assert 'Docker failed' in task['stoppedReason']
    assert 'private-sensitive-value' not in str(task)
    assert 'private-sensitive-value' not in database.with_name('server.log').read_text()


def test_container_removed_during_recovery_resolves_secrets_before_replacement(runtime, emulator, tmp_path):
    import shutil
    import sys
    process, endpoint, database, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    sm = service(endpoint, 'secretsmanager')
    reference = sm.create_secret(Name='config', SecretString='original')['ARN']
    definition(api, containerDefinitions=[container({'PRIVATE': reference})])
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_running BEFORE UPDATE OF document ON ecs_tasks WHEN json_extract(NEW.document,'$.lastStatus')='RUNNING' BEGIN SELECT RAISE(FAIL,'injected completion failure'); END")
    task_arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    failure(database, 'injected completion failure')
    original = docker('ps', '-q', '--filter', 'label=aws-emulated.ecs.owner=' + owner).strip()
    sm.put_secret_value(SecretId=reference, SecretString='replacement')
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_running')
    wrapper = tmp_path / 'docker-racing'
    marker_path = tmp_path / 'removed'
    executable = shutil.which('docker')
    wrapper.write_text(f'''#!{sys.executable}
import os,sys,subprocess
from pathlib import Path
if sys.argv[1]=='inspect' and not Path({str(marker_path)!r}).exists():
 data=subprocess.check_output([{executable!r},*sys.argv[1:]])
 subprocess.check_call([{executable!r},'rm','-fv',sys.argv[2]],stdout=subprocess.DEVNULL)
 Path({str(marker_path)!r}).touch()
 sys.stdout.buffer.write(data)
 raise SystemExit(0)
os.execv({executable!r},[{executable!r},*sys.argv[1:]])
''')
    wrapper.chmod(0o700)
    emulator('--docker', str(wrapper), executable=os.environ.get('AWS_MOCK_ECS_BINARY'))
    task = wait(api, task_arn, 'RUNNING')
    assert not task['containers'][0]['runtimeId'].startswith(original)
    assert environment(task, ['PRIVATE']) == {'PRIVATE': 'replacement'}
    failure(database, 'Container changed during ECS secret preparation')
    api.stop_task(cluster='app', task=task_arn); wait(api, task_arn, 'STOPPED'); empty(owner)


@pytest.mark.skipif(not os.environ.get('AWS_MOCK_TEST_ECS_HOST'), reason='Requires task-role modules and an emulator address reachable from Docker')
def test_secret_credential_endpoint_suppresses_private_task_role_token(runtime, emulator):
    from test_ecs_credentials import role, released_bridge
    process, endpoint, database, owner = runtime
    process.kill(); process.wait(timeout=15)
    emulator('--endpoint', endpoint.replace('127.0.0.1', os.environ['AWS_MOCK_TEST_ECS_HOST']))
    api = client(endpoint); api.create_cluster(clusterName='app')
    arn = role(service(endpoint, 'iam'))
    secret = service(endpoint, 'secretsmanager').create_secret(Name='custom-endpoint', SecretString='http://127.0.0.1:12345/custom')['ARN']
    definition(api, taskRoleArn=arn, containerDefinitions=[container({'AWS_CONTAINER_CREDENTIALS_FULL_URI': secret})])
    task_arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    task = wait(api, task_arn, 'RUNNING')
    assert environment(task, ['AWS_CONTAINER_CREDENTIALS_FULL_URI', 'AWS_CONTAINER_CREDENTIALS_RELATIVE_URI', 'AWS_CONTAINER_AUTHORIZATION_TOKEN']) == {'AWS_CONTAINER_CREDENTIALS_FULL_URI': 'http://127.0.0.1:12345/custom', 'AWS_CONTAINER_CREDENTIALS_RELATIVE_URI': None, 'AWS_CONTAINER_AUTHORIZATION_TOKEN': None}
    api.stop_task(cluster='app', task=task_arn); wait(api, task_arn, 'STOPPED'); released_bridge(database, owner)
    service(endpoint, 'secretsmanager').delete_secret(SecretId=secret, ForceDeleteWithoutRecovery=True)
    failed = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    stopped = wait(api, failed, 'STOPPED'); released_bridge(database, owner)
    assert stopped['stopCode'] == 'TaskFailedToStart' and 'startedAt' not in stopped
    with sqlite3.connect(database) as db:
        sessions = [json.loads(v[0]) for v in db.execute("SELECT document FROM local_credentials WHERE json_extract(document,'$.SessionSourceArn')=?", [failed])]
    assert sessions and all(v['Status'] == 'Inactive' for v in sessions)


@pytest.mark.parametrize('kind', ['secretsmanager', 'ssm'])
def test_encrypted_pending_task_waits_for_kms_module(runtime, emulator, kind):
    binary = os.environ.get('AWS_MOCK_ECS_NO_KMS_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_ECS_NO_KMS_BINARY to check encrypted module recovery')
    process, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    key = service(endpoint, 'kms').create_key()['KeyMetadata']['Arn']
    if kind == 'secretsmanager':
        reference = service(endpoint, kind).create_secret(Name='encrypted', SecretString='encrypted-private', KmsKeyId=key)['ARN']
    else:
        service(endpoint, kind).put_parameter(Name='/encrypted', Type='SecureString', Value='encrypted-private', KeyId=key)
        reference = '/encrypted'
    definition(api, containerDefinitions=[container({'PRIVATE': reference})])
    process.kill(); process.wait(timeout=15)
    process, _, database = emulator(executable=binary)
    task_arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    failure(database, 'Encrypted ECS secrets require the kms module')
    assert api.describe_tasks(cluster='app', tasks=[task_arn])['tasks'][0]['lastStatus'] == 'PENDING'
    empty(owner)
    process.kill(); process.wait(timeout=15); start(emulator)
    task = wait(api, task_arn, 'RUNNING')
    assert environment(task, ['PRIVATE']) == {'PRIVATE': 'encrypted-private'}
    api.stop_task(cluster='app', task=task_arn); wait(api, task_arn, 'STOPPED'); empty(owner)


def test_public_ssm_parameters_by_name_and_accountless_cross_region_arn(runtime):
    _, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    name = '/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64'
    public = service(endpoint, 'ssm', region='eu-west-1').get_parameter(Name=name)['Parameter']
    definition(api, containerDefinitions=[container({'LOCAL':name, 'REMOTE':public['ARN']+':1'})])
    arn = api.run_task(cluster='app',taskDefinition='app')['tasks'][0]['taskArn']
    task = wait(api,arn,'RUNNING')
    assert environment(task,['LOCAL','REMOTE']) == {'LOCAL':public['Value'],'REMOTE':public['Value']}
    api.stop_task(cluster='app',task=arn);wait(api,arn,'STOPPED');empty(owner)
