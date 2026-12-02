"""S3 triggers native Lambda functions across separate processes and databases."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import sqlite3
import threading
from urllib.parse import unquote_plus

import pytest
import requests
from botocore.exceptions import ClientError

from test_discovered_logs import services, events, until
from test_lambda_native import native_create
from test_lambda_runtime import deployment
from test_service_discovery import publish
from test_sns import client, queue, messages

SOURCE = '''import json
def handler(event, context):
 print('NOTIFY '+json.dumps({'event':event,'version':context.function_version,'arn':context.invoked_function_arn}), flush=True)
 return 'accepted'
'''


def captured(logs, name='object-handler'):
    return [json.loads(e['message'].split('NOTIFY ', 1)[1])
            for e in events(logs, '/aws/lambda/'+name) if 'NOTIFY ' in e['message']]


def received(logs, key, name='object-handler'):
    return [r for r in captured(logs, name) if any(unquote_plus(e['s3']['object']['key']) == key for e in r['event'].get('Records', []))]


def configuration(arn, prefix='incoming/'):
    return {'LambdaFunctionConfigurations':[{'Id':'native-function', 'LambdaFunctionArn':arn,
        'Events':['s3:ObjectCreated:*','s3:ObjectRemoved:*'],
        'Filter':{'Key':{'FilterRules':[{'Name':'prefix','Value':prefix}, {'Name':'suffix','Value':'.json'}]}}}]}


def pending(database):
    with sqlite3.connect(database) as db:
        return db.execute('SELECT document,attempts,last_error FROM s3_notifications ORDER BY id').fetchall()


@pytest.fixture
def independent(services):
    _, endpoint, _ = services('logs'); logs = client(endpoint, 'logs')
    target, endpoint, target_db = services('lambda', '--docker', '/does-not-exist'); api = client(endpoint, 'lambda')
    source, endpoint, database = services('s3'); s3 = client(endpoint, 's3')
    s3.create_bucket(Bucket='object-events')
    native_create(api, 'object-handler', SOURCE, Publish=True)
    arn = api.create_alias(FunctionName='object-handler', Name='live', FunctionVersion='1')['AliasArn']
    return s3, api, logs, arn, source, target, database, target_db


def test_filters_versions_alias_rotation_and_no_test_invocation(independent):
    s3, api, logs, arn, _, _, database, target_db = independent
    config = configuration(arn)
    # A validation call must not enqueue a synthetic invocation in Lambda.
    with sqlite3.connect(target_db) as db:
        db.execute("CREATE TRIGGER reject_test BEFORE INSERT ON lambda_events BEGIN SELECT RAISE(FAIL,'validation executed user code'); END")
    s3.put_bucket_notification_configuration(Bucket='object-events', NotificationConfiguration=config)
    with sqlite3.connect(target_db) as db: db.execute('DROP TRIGGER reject_test')
    assert s3.get_bucket_notification_configuration(Bucket='object-events')['LambdaFunctionConfigurations'] == config['LambdaFunctionConfigurations']
    s3.put_bucket_versioning(Bucket='object-events', VersioningConfiguration={'Status':'Enabled'})
    key = 'incoming/space + 界.json'
    obj = s3.put_object(Bucket='object-events', Key=key, Body=b'actual object bytes')
    result = until(lambda: received(logs, key))[0]
    record, = result['event']['Records']
    assert result['version'] == '1' and result['arn'] == arn
    assert record['eventName'] == 'ObjectCreated:Put'
    assert record['s3']['object']['versionId'] == obj['VersionId']
    assert record['s3']['object']['eTag'] == obj['ETag'].strip('"')
    assert record['s3']['object']['size'] == len(b'actual object bytes')
    s3.put_object(Bucket='object-events', Key='filtered.json', Body=b'ignored')
    api.update_function_configuration(FunctionName='object-handler', Environment={'Variables':{'revision':'two'}})
    assert api.publish_version(FunctionName='object-handler')['Version'] == '2'
    api.update_alias(FunctionName='object-handler', Name='live', FunctionVersion='2')
    s3.delete_object(Bucket='object-events', Key=key)
    records = until(lambda: received(logs, key) if len(received(logs, key)) == 2 else None)
    removed = records[1]
    assert removed['version'] == '2' and removed['event']['Records'][0]['eventName'] == 'ObjectRemoved:DeleteMarkerCreated'
    assert int(removed['event']['Records'][0]['s3']['object']['sequencer'],16) > int(record['s3']['object']['sequencer'],16)
    until(lambda: not pending(database))
    assert not received(logs, 'filtered.json')
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name IN ('lambda_functions','lambda_events','logs_groups')").fetchall()


def test_failed_validation_preserves_configuration_and_other_destinations(independent, services):
    s3, api, logs, arn, _, _, _, _ = independent
    s3.put_bucket_notification_configuration(Bucket='object-events', NotificationConfiguration=configuration(arn))
    _, endpoint, _ = services('sqs'); sqs = client(endpoint, 'sqs')
    url, qarn = queue(sqs, 'validation')
    bad = configuration(arn.rsplit(':',1)[0]+':missing')
    bad['QueueConfigurations'] = [{'Id':'queue','QueueArn':qarn,'Events':['s3:ObjectCreated:Put'],
        'Filter':{'Key':{'FilterRules':[{'Name':'prefix','Value':'elsewhere/'}]}}}]
    with pytest.raises(ClientError, match='Unable to validate'):
        s3.put_bucket_notification_configuration(Bucket='object-events', NotificationConfiguration=bad)
    assert s3.get_bucket_notification_configuration(Bucket='object-events')['LambdaFunctionConfigurations'] == configuration(arn)['LambdaFunctionConfigurations']
    assert messages(sqs, url, wait=1) == []
    assert captured(logs) == []
    for foreign in [arn.replace('000000000000','111111111111'), arn.replace('us-east-1','eu-west-1')]:
        with pytest.raises(ClientError, match='same-account, same-region'):
            s3.put_bucket_notification_configuration(Bucket='object-events', NotificationConfiguration=configuration(foreign), SkipDestinationValidation=True)


def test_outage_and_source_restart_retain_events_after_bucket_deletion(independent, services):
    s3, api, logs, arn, source, target, database, _ = independent
    s3.put_bucket_notification_configuration(Bucket='object-events', NotificationConfiguration=configuration(arn))
    target.kill(); target.wait(timeout=10)
    s3.put_object(Bucket='object-events', Key='incoming/pending.json', Body=b'persisted')
    original = until(lambda: pending(database))
    s3.put_bucket_notification_configuration(Bucket='object-events', NotificationConfiguration={})
    s3.delete_object(Bucket='object-events', Key='incoming/pending.json'); s3.delete_bucket(Bucket='object-events')
    source.kill(); source.wait(timeout=10)
    source, _, _ = services('s3', discovery=False)
    assert pending(database)[0][0] == original[0][0]
    services('lambda', '--docker', '/does-not-exist')
    source.terminate(); assert source.wait(timeout=20) == 0
    services('s3')
    delivered = until(lambda: received(logs, 'incoming/pending.json'))
    assert delivered[0]['event'] == json.loads(original[0][0])
    until(lambda: not pending(database))
    assert s3.list_buckets()['Buckets'] == []


def test_lost_source_acknowledgement_replays_the_same_event(independent):
    s3, api, logs, arn, _, _, database, _ = independent
    s3.put_bucket_notification_configuration(Bucket='object-events', NotificationConfiguration=configuration(arn))
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_ack BEFORE DELETE ON s3_notifications BEGIN SELECT RAISE(FAIL,'lost acknowledgement'); END")
    s3.put_object(Bucket='object-events', Key='incoming/replayed.json', Body=b'once')
    deliveries = until(lambda: received(logs, 'incoming/replayed.json') if len(received(logs, 'incoming/replayed.json')) >= 2 else None)
    assert deliveries[0]['event'] == deliveries[1]['event']
    assert pending(database)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_ack')
    until(lambda: not pending(database))


def test_failed_remote_enqueue_keeps_source_event(independent):
    s3, api, logs, arn, _, _, database, target_db = independent
    s3.put_bucket_notification_configuration(Bucket='object-events', NotificationConfiguration=configuration(arn))
    with sqlite3.connect(target_db) as db:
        db.execute("CREATE TRIGGER fail_enqueue BEFORE INSERT ON lambda_events BEGIN SELECT RAISE(FAIL,'queue unavailable'); END")
    s3.put_object(Bucket='object-events', Key='incoming/enqueue.json', Body=b'durable')
    until(lambda: pending(database) if pending(database) and pending(database)[0][1]>0 else None)
    assert captured(logs) == []
    with sqlite3.connect(target_db) as db: db.execute('DROP TRIGGER fail_enqueue')
    assert len(until(lambda: received(logs, 'incoming/enqueue.json'))) == 1
    until(lambda: not pending(database))


@pytest.mark.parametrize('account,region', [('111122223333','eu-west-1'), ('444455556666','us-gov-west-1')])
def test_remote_invocations_preserve_account_region_and_partition(services, account, region):
    _, endpoint, _ = services('logs'); logs = client(endpoint, 'logs', account=account, region=region)
    _, endpoint, _ = services('lambda', '--docker', '/does-not-exist'); api = client(endpoint, 'lambda', account=account, region=region)
    _, endpoint, _ = services('s3'); s3 = client(endpoint, 's3', account=account, region=region)
    partition = 'aws-us-gov' if region.startswith('us-gov-') else 'aws'
    arn = api.create_function(FunctionName='scoped-handler', Runtime='python3.12', Handler='app.handler',
        Role=f'arn:{partition}:iam::{account}:role/test', Code={'ZipFile':deployment(SOURCE)})['FunctionArn']
    s3.create_bucket(Bucket='scoped-bucket', CreateBucketConfiguration={'LocationConstraint':region})
    s3.put_bucket_notification_configuration(Bucket='scoped-bucket', NotificationConfiguration=configuration(arn))
    s3.put_object(Bucket='scoped-bucket', Key='incoming/scoped.json', Body=b'scoped')
    result = until(lambda: received(logs, 'incoming/scoped.json', 'scoped-handler'))[0]
    assert result['arn'] == arn
    record, = result['event']['Records']
    assert record['awsRegion'] == region and record['s3']['bucket']['ownerIdentity']['principalId'] == account
    assert record['s3']['bucket']['arn'] == f'arn:{partition}:s3:::scoped-bucket'
    assert client(services.endpoints['logs'], 'logs').describe_log_groups()['logGroups'] == []


@contextmanager
def delayed_validation(services, tmp_path):
    accepted, release = threading.Event(), threading.Event()
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args): pass
        def do_GET(self):
            with requests.Session() as http:
                http.trust_env = False
                response = http.get(services.endpoints['lambda']+self.path, headers={k:v for k,v in self.headers.items() if k.lower()!='host'}, timeout=5)
            accepted.set(); release.wait(10)
            try:
                self.send_response(response.status_code); self.send_header('content-length',str(len(response.content)))
                self.end_headers(); self.wfile.write(response.content)
            except (BrokenPipeError,ConnectionResetError): pass
    server = ThreadingHTTPServer(('127.0.0.1',0),Handler)
    thread = threading.Thread(target=server.serve_forever,daemon=True); thread.start()
    publish(tmp_path,dict(services.endpoints, **{'lambda':f'http://127.0.0.1:{server.server_port}'}))
    try: yield accepted,release
    finally:
        release.set();server.shutdown();server.server_close();thread.join(timeout=5)
        publish(tmp_path,services.endpoints)


@pytest.mark.parametrize('change', ['tags','delete','recreate'])
def test_configuration_rechecks_bucket_after_remote_validation(independent, services, tmp_path, change):
    s3, api, _, arn, _, _, _, _ = independent
    with delayed_validation(services,tmp_path) as (accepted,release), ThreadPoolExecutor() as pool:
        future = pool.submit(s3.put_bucket_notification_configuration, Bucket='object-events', NotificationConfiguration=configuration(arn))
        assert accepted.wait(5)
        if change == 'tags': s3.put_bucket_tagging(Bucket='object-events', Tagging={'TagSet':[{'Key':'owner','Value':'concurrent'}]})
        else:
            s3.delete_bucket(Bucket='object-events')
            if change == 'recreate': s3.create_bucket(Bucket='object-events')
        release.set()
        if change in ('delete','recreate'):
            with pytest.raises(ClientError, match='NoSuchBucket'): future.result(timeout=10)
            if change == 'recreate':
                assert not s3.get_bucket_notification_configuration(Bucket='object-events').get('LambdaFunctionConfigurations')
        else:
            future.result(timeout=10)
            assert s3.get_bucket_tagging(Bucket='object-events')['TagSet'] == [{'Key':'owner','Value':'concurrent'}]


def test_skipped_validation_retains_events_until_function_exists(independent):
    s3, api, logs, arn, _, _, database, _ = independent
    api.delete_function(FunctionName='object-handler')
    s3.put_bucket_notification_configuration(Bucket='object-events', NotificationConfiguration=configuration(arn), SkipDestinationValidation=True)
    s3.put_object(Bucket='object-events', Key='incoming/created-later.json', Body=b'pending')
    until(lambda: pending(database) if pending(database) and pending(database)[0][2]=='ResourceNotFoundException' else None)
    native_create(api, 'object-handler', SOURCE, Publish=True)
    api.create_alias(FunctionName='object-handler', Name='live', FunctionVersion='1')
    assert len(until(lambda: received(logs, 'incoming/created-later.json'))) == 1
    until(lambda: not pending(database))


@pytest.mark.parametrize('version', ['6.74.0','5.100.0'])
def test_terraform_independent_object_processing_import_update_restart_destroy(services, tmp_path, version):
    import hashlib
    import shutil
    import subprocess
    from pathlib import Path

    processes = {}
    databases = {}
    for service in ['logs','lambda','s3','sts']:
        arguments = ('--docker','/does-not-exist') if service=='lambda' else ()
        processes[service], _, databases[service] = services(service, *arguments)
    s3 = client(services.endpoints['s3'], 's3')
    api = client(services.endpoints['lambda'], 'lambda')
    logs = client(services.endpoints['logs'], 'logs')
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path/'terraform'
    shutil.copytree('tests/terraform/standalone-s3-lambda', work)
    config = work/'main.tf'; config.write_text(config.read_text().replace('= 6.74.0','= '+version))
    shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'), work/'.terraform.lock.hcl')
    (work/'function.zip').write_bytes(deployment((work/'app.py').read_text()))
    settings = {'discovery_file':str(tmp_path/'endpoints.json')}
    def configure(): (work/'settings.auto.tfvars.json').write_text(json.dumps(settings))
    configure()
    def run(*args):
        result = subprocess.run([terraform,*args], cwd=work, capture_output=True, text=True, timeout=180)
        assert result.returncode == 0, result.stdout+result.stderr
        return result.stdout
    def apply(): run('apply','-auto-approve','-input=false','-no-color')
    def unchanged(): assert 'No changes' in run('plan','-detailed-exitcode','-input=false','-no-color')
    name = 'terraform-object-handler'; bucket = 'terraform-independent-function-events'
    def process(key, body, environment):
        version = api.get_alias(FunctionName=name,Name='live')['FunctionVersion']
        s3.put_object(Bucket=bucket,Key=key,Body=body)
        result = until(lambda: received(logs,key,name))[0]
        assert result['version'] == version and result['environment'] == environment
        assert result['digests'] == [hashlib.sha256(body).hexdigest()]
        until(lambda: not pending(databases['s3']))
        return result
    run('init','-input=false','-no-color','-lockfile=readonly'); apply(); unchanged()
    initial = process('incoming/first + 界.json', b'uploaded object processed by native Lambda', 'development')
    for address, identifier in [
        ('aws_s3_bucket.objects',bucket), ('aws_s3_bucket_notification.objects',bucket),
        ('aws_lambda_function.app',name), ('aws_lambda_alias.live',name+'/live'),
        ('aws_lambda_permission.objects',name+':live/AllowS3'),
        ('aws_cloudwatch_log_group.app','/aws/lambda/'+name),
    ]:
        run('state','rm',address); run('import','-input=false','-no-color',address,identifier)
    run('plan','-input=false','-no-color','-out=import.plan')
    plan = json.loads(run('show','-json','import.plan'))
    for resource in plan['resource_changes']:
        change = resource['change']
        assert 'delete' not in change['actions'] and 'create' not in change['actions'], resource
        if change['actions'] == ['no-op']: continue
        unknown = change.get('after_unknown', {})
        changed = {key for key in change['before'].keys() | change['after'].keys()
                   if unknown.get(key) is not True and change['before'].get(key) != change['after'].get(key)}
        allowed = {
            'aws_s3_bucket.objects':{'force_destroy'},
            'aws_lambda_function.app':{'filename','source_code_hash','publish'},
            'aws_lambda_alias.live':set(),
        }
        assert resource['address'] in allowed and changed <= allowed[resource['address']], (resource['address'],changed,change)
    run('apply','-input=false','-no-color','import.plan'); unchanged()
    assert api.get_function_configuration(FunctionName=name,Qualifier=initial['version'])['Version'] == initial['version']
    settings.update(environment='updated',prefix='updated/'); configure(); apply(); unchanged()
    assert {tag['Key']:tag['Value'] for tag in s3.get_bucket_tagging(Bucket=bucket)['TagSet']} == {'Environment':'local','Team':'updated'}
    s3.put_object(Bucket=bucket,Key='incoming/filtered.json',Body=b'ignored after filter update')
    process('updated/second.json',b'updated function configuration','updated')
    before = captured(logs,name)
    for service in ['s3','lambda','logs','sts']:
        processes[service].kill(); processes[service].wait(timeout=10)
    for service in ['logs','lambda','s3','sts']:
        arguments = ('--docker','/does-not-exist') if service=='lambda' else ()
        services(service,*arguments)
    unchanged()
    assert captured(logs,name) == before
    process('updated/restarted.json',b'recovered native invocation','updated')
    assert not received(logs,'incoming/filtered.json',name)
    def drained():
        with sqlite3.connect(databases['lambda']) as db:
            return db.execute('SELECT count(*) FROM lambda_events').fetchone()[0] == 0 and db.execute('SELECT count(*) FROM native_log_deliveries').fetchone()[0] == 0
    until(drained)
    run('destroy','-auto-approve','-input=false','-no-color')
    assert s3.list_buckets()['Buckets'] == []
    assert api.list_functions()['Functions'] == []
    assert logs.describe_log_groups()['logGroups'] == []
    assert list(databases['lambda'].with_suffix('.lambda').iterdir()) == []



@pytest.mark.parametrize('discovery', [False, True])
def test_compiled_lambda_remains_local_with_or_without_discovery(emulator, services, tmp_path, discovery):
    import os
    binary = os.environ.get('AWS_MOCK_S3_LAMBDA_FULL_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_S3_LAMBDA_FULL_BINARY')
    arguments = ['--docker','/does-not-exist']
    if discovery:
        _, log_endpoint, _ = services('logs')
        _, remote_endpoint, _ = services('lambda', '--docker','/does-not-exist')
        remote = client(remote_endpoint,'lambda')
        native_create(remote, 'object-handler', SOURCE.replace("'version':context.function_version", "'version':context.function_version,'source':'remote'"))
        arguments += ['--service-endpoints',str(tmp_path/'endpoints.json')]
    _, endpoint, _ = emulator(*arguments, executable=binary)
    s3 = client(endpoint,'s3'); api = client(endpoint,'lambda')
    logs = client(log_endpoint if discovery else endpoint,'logs')
    arn = native_create(api, 'object-handler', SOURCE.replace("'version':context.function_version", "'version':context.function_version,'source':'local'"))['FunctionArn']
    s3.create_bucket(Bucket='compiled-function-events')
    s3.put_bucket_notification_configuration(Bucket='compiled-function-events',NotificationConfiguration=configuration(arn))
    s3.put_object(Bucket='compiled-function-events',Key='incoming/local.json',Body=b'local destination')
    result = until(lambda: received(logs,'incoming/local.json'))[0]
    assert result['source'] == 'local'


def test_legacy_bucket_and_pending_events_survive_identity_upgrade(services, monkeypatch, tmp_path):
    import os
    previous = os.environ.get('AWS_MOCK_S3_PRE_IDENTITY_BINARY')
    current = os.environ.get('AWS_MOCK_S3_BINARY')
    if not previous or not current: pytest.skip('Set the pre-identity and current S3 executables')
    _, endpoint, _ = services('logs'); logs = client(endpoint,'logs')
    target, endpoint, _ = services('lambda','--docker','/does-not-exist'); api = client(endpoint,'lambda')
    arn = native_create(api,'object-handler',SOURCE)['FunctionArn']
    monkeypatch.setenv('AWS_MOCK_S3_BINARY',previous)
    source, endpoint, database = services('s3'); s3 = client(endpoint,'s3')
    s3.create_bucket(Bucket='legacy-events')
    s3.put_bucket_notification_configuration(Bucket='legacy-events',NotificationConfiguration=configuration(arn),SkipDestinationValidation=True)
    with sqlite3.connect(database) as db:
        assert 'identity' not in json.loads(db.execute('SELECT configuration FROM s3_buckets').fetchone()[0])
    target.kill();target.wait(timeout=10)
    s3.put_object(Bucket='legacy-events',Key='incoming/legacy.json',Body=b'preserved bytes')
    original = pending(database)[0][0]
    source.kill();source.wait(timeout=10)
    monkeypatch.setenv('AWS_MOCK_S3_BINARY',current)
    services('s3');services('lambda','--docker','/does-not-exist')
    assert s3.get_object(Bucket='legacy-events',Key='incoming/legacy.json')['Body'].read() == b'preserved bytes'
    assert until(lambda: received(logs,'incoming/legacy.json'))[0]['event'] == json.loads(original)
    until(lambda: not pending(database))
    s3.put_bucket_notification_configuration(Bucket='legacy-events',NotificationConfiguration={})
    s3.delete_object(Bucket='legacy-events',Key='incoming/legacy.json')
    with delayed_validation(services,tmp_path) as (accepted,release), ThreadPoolExecutor() as pool:
        future = pool.submit(s3.put_bucket_notification_configuration,Bucket='legacy-events',NotificationConfiguration=configuration(arn))
        assert accepted.wait(5)
        s3.delete_bucket(Bucket='legacy-events');s3.create_bucket(Bucket='legacy-events')
        release.set()
        with pytest.raises(ClientError,match='NoSuchBucket'):future.result(timeout=10)
    assert not s3.get_bucket_notification_configuration(Bucket='legacy-events').get('LambdaFunctionConfigurations')
    s3.put_bucket_notification_configuration(Bucket='legacy-events',NotificationConfiguration=configuration(arn))
