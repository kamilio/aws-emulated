"""Zero-ETL metadata against local sources; Redshift replication is unavailable."""
import json
import os
import sqlite3
from datetime import datetime

import pytest
from test_rds import client, error
from test_rds_mysql import PASSWORD, client as mysql_client, create as create_mysql, mysql, sql


TARGET = 'arn:aws:redshift:us-east-1:000000000000:namespace:11111111-2222-3333-4444-555555555555'


def source(state, kind='cluster', **changes):
    document = dict(Engine='aurora-mysql' if kind == 'cluster' else 'mysql',
                    Status='available', DBInstanceStatus='available')
    document.update(changes)
    with sqlite3.connect(state) as db:
        db.execute('INSERT OR REPLACE INTO rds_resources(account,region,kind,name,document) VALUES(?,?,?,?,?)',
                   ('000000000000', 'us-east-1', kind, 'integration-source', json.dumps(document)))
    return f'arn:aws:rds:us-east-1:000000000000:{kind}:integration-source'


def create(api, arn, name='local-integration', **changes):
    return api.create_integration(**(dict(SourceArn=arn, TargetArn=TARGET,
                                         IntegrationName=name) | changes))


def describe(api, identifier):
    return api.describe_integrations(IntegrationIdentifier=identifier)['Integrations'][0]


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_MYSQL') != '1', reason='Requires native MySQL 8 and client tools')
def test_native_integration_metadata_tags_restart_and_scope(emulator, mysql):
    process, endpoint, state = emulator('--mysql-server', mysql[0], '--mysql-client', mysql[1])
    api = mysql_client(endpoint)
    database = create_mysql(api)
    sql(mysql, state, database['Endpoint'], 'CREATE TABLE jobs(id INT PRIMARY KEY); INSERT INTO jobs VALUES(42)')
    context = {'purpose<&>': 'local "metadata" & <only>'}
    created = create(api, database['DBInstanceArn'], Description='Local <metadata> & source',
                     DataFilter='include:app.*', KMSKeyId='alias/local-integration',
                     AdditionalEncryptionContext=context, Tags=[dict(Key='purpose', Value='test')])
    arn = created['IntegrationArn']
    identifier = arn.rsplit(':', 1)[1]
    assert created['Status'] == 'needs_attention'
    assert created['Errors'][0]['ErrorCode'] == 'LocalReplicationUnavailable'
    assert 'replication' in created['Errors'][0]['ErrorMessage'].lower()
    assert isinstance(created['CreateTime'], datetime)
    assert created['AdditionalEncryptionContext'] == context
    assert created['KMSKeyId'] == 'alias/local-integration'
    assert created['DataFilter'] == 'include:app.*'
    assert created['Description'] == 'Local <metadata> & source'
    assert created['SourceArn'] == database['DBInstanceArn'] and created['TargetArn'] == TARGET
    stored = describe(api, arn)
    assert describe(api, identifier) == stored
    assert stored['Tags'] == [dict(Key='purpose', Value='test')]
    error('IntegrationAlreadyExistsFault', create, api=api, arn=database['DBInstanceArn'])
    error('InvalidDBInstanceState', api.delete_db_instance,
          DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    api.add_tags_to_resource(ResourceName=arn, Tags=[dict(Key='purpose', Value='updated'), dict(Key='extra', Value='value')])
    api.remove_tags_from_resource(ResourceName=arn, TagKeys=['extra'])
    assert api.list_tags_for_resource(ResourceName=arn)['TagList'] == [dict(Key='purpose', Value='updated')]
    modified = api.modify_integration(IntegrationIdentifier=identifier, IntegrationName='renamed',
                                      Description='', DataFilter='include:app.jobs')
    assert modified['IntegrationArn'] == arn and modified['IntegrationName'] == 'renamed'
    assert modified['Status'] == 'needs_attention' and modified['Description'] == ''
    assert modified['DataFilter'] == 'include:app.jobs'
    stored = describe(api, arn)
    assert stored['Tags'] == [dict(Key='purpose', Value='updated')]
    assert stored['AdditionalEncryptionContext'] == context
    for other in [client(endpoint, region='us-west-2'), client(endpoint, account='222222222222')]:
        assert other.describe_integrations()['Integrations'] == []
        for operation in [other.describe_integrations, other.modify_integration, other.delete_integration]:
            error('IntegrationNotFoundFault', operation, IntegrationIdentifier=arn)
    process.terminate()
    process.wait(timeout=20)
    emulator()
    assert describe(api, arn) == stored
    assert sql(mysql, state, database['Endpoint'], 'SELECT id FROM jobs') == '42'
    deleted = api.delete_integration(IntegrationIdentifier=arn)
    assert deleted['IntegrationArn'] == arn and deleted['Status'] == 'deleting'
    for operation in [api.describe_integrations, api.modify_integration, api.delete_integration]:
        failure = error('IntegrationNotFoundFault', operation, IntegrationIdentifier=identifier)
        assert failure['ResponseMetadata']['HTTPStatusCode'] == 404
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)


def test_integration_filters_pagination_and_modify_conflicts(emulator):
    _, endpoint, state = emulator()
    api = client(endpoint)
    arn = source(state)
    for index in range(21):
        create(api, arn, name=f'integration-{index:02d}')
    first = api.describe_integrations(MaxRecords=20)
    second = api.describe_integrations(MaxRecords=20, Marker=first['Marker'])
    assert len(first['Integrations']) == 20 and len(second['Integrations']) == 1
    assert 'Marker' not in second
    assert len({item['IntegrationArn'] for item in first['Integrations'] + second['Integrations']}) == 21
    filtered = api.describe_integrations(Filters=[dict(Name='integration-name', Values=['integration-00']),
        dict(Name='source-arn', Values=[arn]), dict(Name='target-arn', Values=[TARGET]),
        dict(Name='status', Values=['needs_attention'])])['Integrations']
    assert len(filtered) == 1 and filtered[0]['IntegrationName'] == 'integration-00'
    assert api.describe_integrations(Filters=[dict(Name='status', Values=['active'])])['Integrations'] == []
    integration = filtered[0]
    error('IntegrationConflictOperationFault', api.modify_integration,
          IntegrationIdentifier=integration['IntegrationArn'], IntegrationName='integration-01')
    error('InvalidParameterValue', api.modify_integration,
          IntegrationIdentifier=integration['IntegrationArn'], IntegrationName='bad--name', Description='not saved')
    assert describe(api, integration['IntegrationArn']) == integration
    error('InvalidParameterValue', api.describe_integrations, Filters=[dict(Name='unknown', Values=['x'])])
    error('InvalidParameterValue', api.describe_integrations, Filters=[dict(Name='status', Values=[])])
    error('InvalidParameterValue', api.describe_integrations, Marker='invalid')
    error('InvalidParameterValue', api.describe_integrations, MaxRecords=19)
    error('InvalidParameterValue', api.describe_integrations, Marker=first['Marker'],
          Filters=[dict(Name='status', Values=['active'])])


def test_integration_validation_does_not_admit_metadata(emulator):
    _, endpoint, state = emulator()
    api = client(endpoint)
    arn = source(state)
    for changes in [dict(IntegrationName='bad--name'), dict(TargetArn='not-a-redshift-namespace'),
                    dict(TargetArn=TARGET.replace('us-east-1', 'us-west-2')),
                    dict(SourceArn=arn.replace('us-east-1', 'us-west-2'))]:
        error('InvalidParameterValue', create, api=api, arn=arn, **changes)
    error('DBClusterNotFoundFault', create, api=api, arn=arn + '-missing')
    error('DBInstanceNotFound', create, api=api,
          arn='arn:aws:rds:us-east-1:000000000000:db:missing')
    for changes in [dict(Status='stopped'), dict(Engine='postgres')]:
        source(state, **changes)
        error('IntegrationConflictOperationFault', create, api=api, arn=arn)
    assert api.describe_integrations()['Integrations'] == []


@pytest.mark.parametrize('engine', ['aurora-mysql', 'aurora-postgresql'])
def test_integration_aurora_source_and_serverless_target(emulator, engine):
    _, endpoint, state = emulator()
    api = client(endpoint)
    arn = source(state, Engine=engine)
    target = 'arn:aws:redshift-serverless:us-east-1:222222222222:namespace/11111111-2222-3333-4444-555555555555'
    created = create(api, arn, TargetArn=target)
    stored = describe(api, created['IntegrationArn'])
    assert stored['SourceArn'] == arn and stored['TargetArn'] == target
    assert stored['Status'] == 'needs_attention' and stored['Errors']


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_MYSQL') != '1', reason='Requires native MySQL 8 and client tools')
def test_aurora_source_survives_integration_deletion(emulator, mysql):
    _, endpoint, state = emulator('--mysql-server', mysql[0], '--mysql-client', mysql[1])
    api = mysql_client(endpoint)
    cluster = api.create_db_cluster(
        DBClusterIdentifier='warehouse-source', Engine='aurora-mysql',
        EngineVersion='8.0.mysql_aurora.3.08.2', MasterUsername='developer',
        MasterUserPassword=PASSWORD, DatabaseName='app', BackupRetentionPeriod=0,
    )['DBCluster']
    api.create_db_instance(DBInstanceIdentifier='writer', DBClusterIdentifier='warehouse-source',
                           Engine='aurora-mysql', EngineVersion='8.0', DBInstanceClass='db.r6g.large')
    writer = dict(Address=cluster['Endpoint'], Port=cluster['Port'])
    sql(mysql, state, writer, 'CREATE TABLE jobs(id INT PRIMARY KEY); INSERT INTO jobs VALUES(71)')
    integration = create(api, cluster['DBClusterArn'])
    assert integration['Status'] == 'needs_attention'
    api.delete_integration(IntegrationIdentifier=integration['IntegrationArn'])
    assert sql(mysql, state, writer, 'SELECT id FROM jobs') == '71'
    integration = create(api, cluster['DBClusterArn'])
    api.delete_db_instance(DBInstanceIdentifier='writer')
    blocked = error('InvalidDBClusterStateFault', api.delete_db_cluster,
                    DBClusterIdentifier='warehouse-source', SkipFinalSnapshot=True)
    assert 'integration' in blocked['Error']['Message']
    api.delete_integration(IntegrationIdentifier=integration['IntegrationArn'])
    api.delete_db_cluster(DBClusterIdentifier='warehouse-source', SkipFinalSnapshot=True)


def test_empty_query_requests_reach_integration_handlers(emulator):
    import boto3
    from botocore.config import Config

    _, endpoint, _ = emulator()
    api = boto3.client('rds', endpoint_url=endpoint, region_name='us-east-1',
                       aws_access_key_id='test', aws_secret_access_key='test',
                       config=Config(parameter_validation=False, retries={'max_attempts': 0}))
    assert api.describe_integrations()['Integrations'] == []
    for operation in (api.create_integration, api.modify_integration, api.delete_integration):
        error('InvalidParameterValue', operation)
