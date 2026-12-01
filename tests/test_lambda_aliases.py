import json
import os
import sqlite3
import time

import boto3
import pytest
import requests
from botocore.exceptions import ClientError
from botocore.config import Config

from test_lambda import create, deployment
from test_lambda_runtime import client, containers, invoke
from test_lambda_async import sqs_client, destination, event, receive, event_row
from test_lambda_sqs import setup, arn, receive as receive_batch, wait_empty


def versions(api, name):
    create(api, name, Publish=True)
    api.update_function_code(FunctionName=name, ZipFile=deployment('def handler(event, context):\n return "second"\n'), Publish=True)
    return api.create_alias(FunctionName=name, Name='stable', FunctionVersion='1', Description='first release')


@pytest.mark.parametrize('form', ['name', 'arn', 'partial'])
@pytest.mark.parametrize('embedded', [False, True])
def test_alias_reads_preserve_identity_and_pin_downloads(emulator, name, form, embedded):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    alias = versions(api, name)
    base = alias['AliasArn'].removesuffix(':stable')
    reference = {'name':name, 'arn':base, 'partial':base.split(':', 4)[4]}[form]
    request = {'FunctionName':reference + ':stable'} if embedded else {'FunctionName':reference, 'Qualifier':'stable'}
    function = api.get_function(**request)
    original_zip = requests.get(function['Code']['Location'], timeout=5).content
    for configuration in [function['Configuration'], api.get_function_configuration(**request)]:
        assert configuration['FunctionArn'] == alias['AliasArn']
        assert configuration['Version'] == '1'
        assert configuration['CodeSha256'] == api.get_function_configuration(FunctionName=name, Qualifier='1')['CodeSha256']
    api.update_alias(FunctionName=name, Name='stable', FunctionVersion='2')
    assert requests.get(function['Code']['Location'], timeout=5).content == original_zip
    assert api.get_function_configuration(**request)['Version'] == '2'


def test_alias_lifecycle_validation_revisions_and_persistence(emulator, name):
    process, endpoint, database = emulator()
    api = boto3.client('lambda', endpoint_url=endpoint, region_name='us-east-1', aws_access_key_id='test', aws_secret_access_key='test', config=Config(parameter_validation=False, retries={'max_attempts':0}))
    alias = versions(api, name)
    with pytest.raises(ClientError, match='ResourceConflictException'):
        api.create_alias(FunctionName=name, Name='stable', FunctionVersion='2')
    with pytest.raises(ClientError, match='PreconditionFailedException'):
        api.update_alias(FunctionName=name, Name='stable', FunctionVersion='2', RevisionId='stale')
    for options in [dict(FunctionVersion='$LATEST'), dict(FunctionVersion='stable'),
        dict(RoutingConfig={'AdditionalVersionWeights':{'1':0.5}}),
        dict(RoutingConfig={'AdditionalVersionWeights':{'2':-0.1}}),
        dict(RoutingConfig={'AdditionalVersionWeights':{'2':1.1}}),
        dict(RoutingConfig={'AdditionalVersionWeights':{'$LATEST':0.5}}),
        dict(RoutingConfig={'AdditionalVersionWeights':{'2':0.2,'3':0.3}}),
        dict(Description='x'*257)]:
        with pytest.raises(ClientError):
            api.update_alias(FunctionName=name, Name='stable', **options)
        assert api.get_alias(FunctionName=name, Name='stable')['RevisionId'] == alias['RevisionId']
    for invalid in ['123', '$LATEST', 'a.b', 'a'*129]:
        with pytest.raises(ClientError):
            api.create_alias(FunctionName=name, Name=invalid, FunctionVersion='1')
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        api.create_alias(FunctionName=name, Name='missing', FunctionVersion='999')
    # Weighted versions must have the same execution role.
    api.update_function_configuration(FunctionName=name, Role='arn:aws:iam::000000000000:role/other')
    api.publish_version(FunctionName=name)
    with pytest.raises(ClientError, match='same execution role'):
        api.update_alias(FunctionName=name, Name='stable', RoutingConfig={'AdditionalVersionWeights':{'3':0.5}})
    updated = api.update_alias(FunctionName=name, Name='stable', RevisionId=alias['RevisionId'], RoutingConfig={'AdditionalVersionWeights':{'2':0.25}})
    assert updated['RevisionId'] != alias['RevisionId']
    for version in ['1', '2']:
        with pytest.raises(ClientError, match='ResourceConflictException'):
            api.delete_function(FunctionName=name, Qualifier=version)
    with pytest.raises(ClientError, match='Use DeleteAlias'):
        api.delete_function(FunctionName=name, Qualifier='stable')
    api.create_alias(FunctionName=name, Name='beta', FunctionVersion='2')
    pages = api.get_paginator('list_aliases').paginate(FunctionName=name, PaginationConfig={'PageSize':1})
    assert [alias['Name'] for page in pages for alias in page['Aliases']] == ['beta','stable']
    assert [a['Name'] for a in api.list_aliases(FunctionName=name, FunctionVersion='2')['Aliases']] == ['beta']
    for account, region in [('111111111111','us-east-1'), ('test','us-west-2')]:
        isolated = boto3.client('lambda', endpoint_url=endpoint, aws_access_key_id=account, aws_secret_access_key='test', region_name=region)
        with pytest.raises(ClientError, match='ResourceNotFoundException'):
            isolated.get_alias(FunctionName=name, Name='stable')
    process.kill()
    process.wait(timeout=10)
    emulator()
    persisted = api.get_alias(FunctionName=name, Name='stable')
    assert persisted['RevisionId'] == updated['RevisionId']
    assert persisted['RoutingConfig'] == {'AdditionalVersionWeights':{'2':0.25}}
    api.update_alias(FunctionName=name, Name='stable', FunctionVersion='2', RoutingConfig={})
    api.delete_function(FunctionName=name, Qualifier='1')
    api.delete_alias(FunctionName=name, Name='beta')
    api.delete_function(FunctionName=name)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM lambda_aliases').fetchone()[0] == 0


@pytest.fixture
def runtime():
    if os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1':
        pytest.skip('Set AWS_MOCK_TEST_LAMBDA=1 with a reachable Docker daemon')


def test_alias_weighted_execution_context_and_shared_warm_state(emulator, name, runtime):
    from test_lambda_runtime import create as runtime_create
    _, endpoint, database = emulator()
    api = client(endpoint)
    runtime_create(api, name, Publish=True)
    api.update_function_configuration(FunctionName=name, Description='second')
    api.publish_version(FunctionName=name)
    alias = api.create_alias(FunctionName=name, Name='live', FunctionVersion='1')
    assert invoke(api, name, Qualifier='1')[1]['counter'] == 1
    response, first = invoke(api, alias['AliasArn'])
    assert response['ExecutedVersion'] == first['version'] == '1'
    assert first['arn'] == alias['AliasArn']
    assert first['counter'] == 2
    for weight, expected in [(1.0,'2'),(0.0,'1')]:
        api.update_alias(FunctionName=name, Name='live', RoutingConfig={'AdditionalVersionWeights':{'2':weight}})
        for _ in range(2):
            response, result = invoke(api, name, Qualifier='live')
            assert response['ExecutedVersion'] == result['version'] == expected
            assert result['arn'] == alias['AliasArn']
        # Reads always describe the primary, even at 100% secondary traffic.
        assert api.get_function_configuration(FunctionName=name, Qualifier='live')['Version'] == '1'
    api.update_alias(FunctionName=name, Name='live', RoutingConfig={'AdditionalVersionWeights':{'2':0.5}})
    observed = set()
    for _ in range(64):
        response, result = invoke(api, name, Qualifier='live')
        assert response['ExecutedVersion'] == result['version']
        assert result['arn'] == alias['AliasArn']
        observed.add(result['version'])
        if observed == {'1','2'}: break
    assert observed == {'1','2'}
    assert len(containers(database)) == 2
    api.delete_alias(FunctionName=name, Name='live')
    assert len(containers(database)) == 2
    assert invoke(api, name, Qualifier='1')[1]['counter'] > 2
    api.delete_function(FunctionName=name)
    assert containers(database) == []


def test_alias_async_destinations_keep_requested_and_executed_identity(emulator, name, runtime):
    from test_lambda_runtime import create as runtime_create
    _, endpoint, database = emulator()
    api, sqs = client(endpoint), sqs_client(endpoint)
    runtime_create(api, name, Publish=True)
    api.update_function_configuration(FunctionName=name, Description='second')
    api.publish_version(FunctionName=name)
    alias = api.create_alias(FunctionName=name, Name='live', FunctionVersion='1', RoutingConfig={'AdditionalVersionWeights':{'2':1.0}})
    queue = destination(api, sqs, name, qualifier='live')
    assert api.get_function_event_invoke_config(FunctionName=name, Qualifier='live')['FunctionArn'] == alias['AliasArn']
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        api.get_function_event_invoke_config(FunctionName=name, Qualifier='1')
    event(api, name, {'target':'weighted alias'}, Qualifier='live')
    record = receive(sqs, queue)
    assert record['requestContext']['functionArn'] == alias['AliasArn']
    assert record['responseContext']['executedVersion'] == '2'
    assert record['responsePayload']['version'] == '2'
    assert record['responsePayload']['arn'] == alias['AliasArn']
    api.update_alias(FunctionName=name, Name='live', FunctionVersion='2', RoutingConfig={})
    assert api.get_function_event_invoke_config(FunctionName=name, Qualifier='live')['MaximumRetryAttempts'] == 0
    api.delete_alias(FunctionName=name, Name='live')
    assert api.list_function_event_invoke_configs(FunctionName=name)['FunctionEventInvokeConfigs'] == []
    assert event_row(database, lambda row: row is None) is None
    api.delete_function(FunctionName=name)


def test_alias_sqs_mapping_follows_updates_and_survives_target_deletion(emulator, name, runtime):
    process, endpoint, database = emulator()
    api, sqs, queue, audit = setup(endpoint, name, publish=True)
    api.update_function_configuration(FunctionName=name, Description='second')
    api.publish_version(FunctionName=name)
    alias = api.create_alias(FunctionName=name, Name='live', FunctionVersion='1')
    mapping = api.create_event_source_mapping(FunctionName=alias['AliasArn'], EventSourceArn=arn(sqs,queue), BatchSize=1)
    identifier = mapping['UUID']
    assert mapping['FunctionArn'] == alias['AliasArn']
    for version in ['1','2']:
        api.update_alias(FunctionName=name, Name='live', FunctionVersion=version)
        sqs.send_message(QueueUrl=queue, MessageBody='version ' + version)
        assert receive_batch(sqs,audit)['version'] == version
        wait_empty(sqs,queue)
    api.update_alias(FunctionName=name, Name='live', FunctionVersion='1', RoutingConfig={'AdditionalVersionWeights':{'2':1.0}})
    sqs.send_message(QueueUrl=queue, MessageBody='weighted secondary')
    assert receive_batch(sqs,audit)['version'] == '2'
    wait_empty(sqs,queue)
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert api.get_event_source_mapping(UUID=identifier)['FunctionArn'] == alias['AliasArn']
    sqs.send_message(QueueUrl=queue, MessageBody='after restart')
    assert receive_batch(sqs,audit)['version'] == '2'
    wait_empty(sqs,queue)
    api.delete_alias(FunctionName=name, Name='live')
    sqs.send_message(QueueUrl=queue, MessageBody='held until alias is recreated')
    time.sleep(.5)
    assert api.get_event_source_mapping(UUID=identifier)['State'] == 'Enabled'
    assert sqs.get_queue_attributes(QueueUrl=queue, AttributeNames=['ApproximateNumberOfMessages'])['Attributes']['ApproximateNumberOfMessages'] == '1'
    api.create_alias(FunctionName=name, Name='live', FunctionVersion='1')
    assert receive_batch(sqs,audit)['version'] == '1'
    wait_empty(sqs,queue)
    api.delete_function(FunctionName=name)
    assert api.get_event_source_mapping(UUID=identifier)['FunctionArn'] == alias['AliasArn']
    assert containers(database) == []
    api.delete_event_source_mapping(UUID=identifier)


def test_legacy_lambda_targets_migrate_without_losing_pending_work(emulator, name):
    process, endpoint, database = emulator()
    api, sqs, queue, _ = setup(endpoint, name, publish=True)
    config = api.put_function_event_invoke_config(FunctionName=name, Qualifier='1', MaximumRetryAttempts=1)
    mapping = api.create_event_source_mapping(FunctionName=name + ':1', EventSourceArn=arn(sqs,queue), Enabled=False, Tags={'migration':'keep'})
    sqs.send_message(QueueUrl=queue, MessageBody='pending message')
    message = sqs.receive_message(QueueUrl=queue, VisibilityTimeout=120)['Messages'][0]
    message.pop('Body')
    process.terminate()
    process.wait(timeout=20)
    # These are the on-disk layouts before aliases, including exact-version FKs.
    layouts = {
        'lambda_event_configs': '''account TEXT NOT NULL, region TEXT NOT NULL, name TEXT NOT NULL, version TEXT NOT NULL, document TEXT NOT NULL, PRIMARY KEY(account,region,name,version)''',
        'lambda_events': '''id TEXT PRIMARY KEY, account TEXT NOT NULL, region TEXT NOT NULL, name TEXT NOT NULL, version TEXT NOT NULL, payload BLOB NOT NULL, created REAL NOT NULL, available REAL NOT NULL, claimed INTEGER NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0, failures INTEGER NOT NULL DEFAULT 0, terminal TEXT, response BLOB''',
        'lambda_mappings': '''id TEXT PRIMARY KEY, account TEXT NOT NULL, region TEXT NOT NULL, source TEXT NOT NULL, name TEXT NOT NULL, version TEXT NOT NULL, document TEXT NOT NULL, tags TEXT NOT NULL, pending TEXT NOT NULL DEFAULT '[]', window_started REAL, claimed INTEGER NOT NULL DEFAULT 0, next_poll REAL NOT NULL DEFAULT 0, revision INTEGER NOT NULL DEFAULT 0, UNIQUE(account,region,source,name,version)''',
    }
    snapshots = {}
    with sqlite3.connect(database) as db:
        db.execute('ALTER TABLE lambda_events DROP COLUMN executed_version')
        db.execute('INSERT INTO lambda_events(id,account,region,name,version,payload,created,available,claimed,attempts,failures,terminal,response) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',
            ('legacy-event','000000000000','us-east-1',name,'1',b'{"input":"persist"}',time.time(),time.time()+3600,1,2,1,'Success',b'{"output":"keep"}'))
        db.execute('UPDATE lambda_mappings SET pending=?,window_started=?,claimed=1,revision=7 WHERE id=?', (json.dumps([message]),time.time(),mapping['UUID']))
        for table, columns in layouts.items():
            db.execute(f'ALTER TABLE {table} RENAME TO {table}_current')
            db.execute(f'CREATE TABLE {table} ({columns}, FOREIGN KEY(account,region,name,version) REFERENCES lambda_functions(account,region,name,version) ON DELETE CASCADE)')
            db.execute(f'INSERT INTO {table} SELECT * FROM {table}_current')
            db.execute(f'DROP TABLE {table}_current')
            assert db.execute(f'PRAGMA foreign_key_list({table})').fetchall()
            snapshots[table] = db.execute(f'SELECT * FROM {table}').fetchall()
        db.execute('DROP TABLE lambda_aliases')
    process, _, _ = emulator()
    with sqlite3.connect(database) as db:
        db.row_factory = sqlite3.Row
        for table in layouts:
            assert db.execute(f'PRAGMA foreign_key_list({table})').fetchall() == []
            rows = db.execute(f'SELECT * FROM {table}').fetchall()
            actual = []
            for row in rows:
                values = dict(row)
                if 'claimed' in values:
                    assert values['claimed'] == 0
                    values['claimed'] = 1
                values.pop('executed_version',None)
                actual.append(tuple(values.values()))
            assert actual == snapshots[table]
        assert db.execute('PRAGMA foreign_key_check').fetchall() == []
        assert db.execute("SELECT name FROM sqlite_master WHERE type='index' AND name='lambda_events_ready'").fetchone()
    assert api.get_function_event_invoke_config(FunctionName=name, Qualifier='1')['FunctionArn'] == config['FunctionArn']
    assert api.list_tags(Resource=mapping['EventSourceMappingArn'])['Tags'] == {'migration':'keep'}
    api.create_alias(FunctionName=name, Name='live', FunctionVersion='1')
    api.put_function_event_invoke_config(FunctionName=name, Qualifier='live', MaximumRetryAttempts=0)
    process.terminate()
    process.wait(timeout=20)
    emulator()
    assert api.get_alias(FunctionName=name, Name='live')['FunctionVersion'] == '1'
    api.delete_function(FunctionName=name)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM lambda_events').fetchone()[0] == 0
        assert db.execute('SELECT COUNT(*) FROM lambda_event_configs').fetchone()[0] == 0
        assert db.execute('SELECT pending FROM lambda_mappings').fetchone()[0] == json.dumps([message])
    api.delete_event_source_mapping(UUID=mapping['UUID'])
    assert sqs.receive_message(QueueUrl=queue)['Messages'][0]['Body'] == 'pending message'


def test_completed_alias_event_keeps_executed_version_after_restart_and_retarget(emulator, name):
    process, endpoint, database = emulator('--lambda-docker','--docker', '/unavailable-docker-for-terminal-event')
    api, sqs = client(endpoint), sqs_client(endpoint)
    alias = versions(api,name)
    queue = destination(api,sqs,name,qualifier='stable')
    api.update_alias(FunctionName=name, Name='stable', FunctionVersion='2')
    process.terminate()
    process.wait(timeout=20)
    # Recover after handler success was committed but before destination delivery.
    with sqlite3.connect(database) as db:
        db.execute('INSERT INTO lambda_events(id,account,region,name,version,payload,created,available,claimed,attempts,terminal,response,executed_version) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',
            ('completed-event','000000000000','us-east-1',name,'stable',b'{}',time.time(),0,1,1,'Success',b'{"old":"result"}','1'))
    emulator()
    record = receive(sqs,queue)
    assert record['requestContext']['functionArn'] == alias['AliasArn']
    assert record['responseContext']['executedVersion'] == '1'
    assert record['responsePayload'] == {'old':'result'}
    assert event_row(database,lambda row:row is None) is None


def test_alias_async_admission_pins_version_across_retarget_and_restart(emulator, name, runtime):
    from test_lambda_runtime import create as runtime_create
    process, endpoint, database = emulator('--lambda-docker','--docker','/unavailable-docker-before-restart')
    api, sqs = client(endpoint), sqs_client(endpoint)
    runtime_create(api,name,Publish=True)
    api.update_function_configuration(FunctionName=name,Description='second')
    api.publish_version(FunctionName=name)
    alias = api.create_alias(FunctionName=name,Name='live',FunctionVersion='1',RoutingConfig={'AdditionalVersionWeights':{'2':1.0}})
    queue = destination(api,sqs,name,qualifier='live')
    event(api,name,{'admitted':'second'},Qualifier='live')
    row = event_row(database,lambda row:row is not None and row['attempts'] >= 1 and not row['claimed'])
    assert row['executed_version'] == '2'
    api.update_alias(FunctionName=name,Name='live',RoutingConfig={})
    process.kill()
    process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        db.execute('UPDATE lambda_events SET available=0')
    emulator('--lambda-docker','--docker','docker')
    record = receive(sqs,queue)
    assert record['requestContext']['functionArn'] == alias['AliasArn']
    assert record['responseContext']['executedVersion'] == '2'
    assert record['responsePayload']['version'] == '2'
    assert record['responsePayload']['arn'] == alias['AliasArn']
    api.delete_function(FunctionName=name)


def test_alias_mapping_visibility_covers_both_weighted_versions(emulator, name):
    _, endpoint, _ = emulator()
    api, sqs, queue, _ = setup(endpoint,name,publish=True)
    api.update_function_configuration(FunctionName=name,Timeout=10)
    api.publish_version(FunctionName=name)
    alias = api.create_alias(FunctionName=name,Name='live',FunctionVersion='1',RoutingConfig={'AdditionalVersionWeights':{'2':0.1}})
    with pytest.raises(ClientError,match='visibility timeout'):
        api.create_event_source_mapping(FunctionName=alias['AliasArn'],EventSourceArn=arn(sqs,queue))
    sqs.set_queue_attributes(QueueUrl=queue,Attributes={'VisibilityTimeout':'10'})
    mapping = api.create_event_source_mapping(FunctionName=alias['AliasArn'],EventSourceArn=arn(sqs,queue),Enabled=False)
    assert mapping['FunctionArn'] == alias['AliasArn']


def test_expired_alias_event_reports_admitted_numeric_version(emulator, name):
    process, endpoint, database = emulator('--lambda-docker','--docker','/unavailable-docker-for-expired-event')
    api, sqs = client(endpoint), sqs_client(endpoint)
    versions(api,name)
    api.update_alias(FunctionName=name,Name='stable',RoutingConfig={'AdditionalVersionWeights':{'2':1.0}})
    queue = destination(api,sqs,name,qualifier='stable',age=60)
    event(api,name,{'expire':True},Qualifier='stable')
    api.update_alias(FunctionName=name,Name='stable',RoutingConfig={})
    process.kill()
    process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        db.execute('UPDATE lambda_events SET created=?,available=?',(time.time()-120,time.time()+3600))
    emulator()
    record = receive(sqs,queue)
    assert record['requestContext']['condition'] == 'EventAgeExceeded'
    assert record['responseContext']['executedVersion'] == '2'


def test_async_omitted_limits_stay_absent_but_apply_delivery_defaults(emulator, name, runtime):
    from test_lambda_runtime import create as runtime_create
    _, endpoint, database = emulator()
    api, sqs = client(endpoint), sqs_client(endpoint)
    runtime_create(api,name,'def handler(event, context):\n raise ValueError("retry me")\n')
    queue = sqs.create_queue(QueueName=name)['QueueUrl']
    config = api.put_function_event_invoke_config(FunctionName=name, DestinationConfig={'OnFailure':{'Destination':arn(sqs,queue)}})
    assert 'MaximumRetryAttempts' not in config
    assert 'MaximumEventAgeInSeconds' not in config
    assert config['FunctionArn'].endswith(':$LATEST')
    event(api,name,{})
    for failure in [1,2]:
        row = event_row(database,lambda row:row is not None and row['failures'] == failure and not row['claimed'])
        assert row['attempts'] == failure
        assert row['available'] - time.time() >= 60 * failure - 5
        with sqlite3.connect(database) as db:
            db.execute('UPDATE lambda_events SET available=0')
    record = receive(sqs,queue)
    assert record['requestContext']['condition'] == 'RetriesExhausted'
    assert record['requestContext']['approximateInvokeCount'] == 3
    assert record['responsePayload']['errorType'] == 'ValueError'
    api.delete_function(FunctionName=name)
