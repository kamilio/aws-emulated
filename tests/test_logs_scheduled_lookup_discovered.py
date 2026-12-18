"""Scheduled encrypted lookup refreshes use independent IAM, STS, and KMS."""
import sqlite3

from test_discovered_logs import services
from test_logs import client, setup
from test_logs_insights import put
from test_logs_scheduled_delivery import history, service, trigger
from test_logs_scheduled_destination_roles import allow, policy, statuses, trust
from test_logs_scheduled_lookup import next_history, rows


def test_discovered_scheduled_encrypted_lookup_refresh_and_recovery(services, name):
    _, endpoint, database = services('logs')
    api = client(endpoint)
    _, endpoint, _ = services('iam')
    iam = service(endpoint, 'iam')
    _, endpoint, _ = services('sts')
    account = service(endpoint, 'sts').get_caller_identity()['Account']
    _, endpoint, _ = services('kms')
    kms = service(endpoint, 'kms')
    key = kms.create_key()['KeyMetadata']['Arn']
    setup(api, name)
    put(api, name, [{'text': 'alpha'}, {'text': 'beta'}])
    table = name.replace('-', '_')
    table_arn = f'arn:aws:logs:us-east-1:{account}:lookup-table:{table}'
    query = iam.create_role(RoleName='query', AssumeRolePolicyDocument=trust())['Role']['Arn']
    delivery = iam.create_role(RoleName='delivery', AssumeRolePolicyDocument=trust())['Role']['Arn']
    policy(iam, 'query', [allow(['logs:StartQuery', 'logs:GetQueryResults'], '*')])
    policy(iam, 'delivery', [
        allow(['logs:CreateLookupTable', 'logs:UpdateLookupTable'], table_arn),
        allow('logs:GetQueryResults', '*'),
        allow(['kms:GenerateDataKey', 'kms:Decrypt'], key)])
    destinations = {'lookupTableConfiguration': {
        'tableName': table, 'roleArn': delivery, 'kmsKeyId': key,
        'tags': {'owner': 'scheduled'}}}
    scheduled = api.create_scheduled_query(name=name, queryLanguage='CWLI',
        queryString='fields text | sort text asc', logGroupIdentifiers=[name],
        startTimeOffset=3600, scheduleExpression='cron(0 0 1 1 ? 2199)',
        executionRoleArn=query, destinationConfiguration=destinations)['scheduledQueryArn']
    trigger(database)
    first = history(api, scheduled)
    assert statuses(first) == {'LOOKUP_TABLE': 'COMPLETE'}, first
    assert first['destinations'][0]['processedIdentifier'] == table_arn
    assert rows(api, table_arn) == [{'text': 'alpha'}, {'text': 'beta'}]
    assert api.get_lookup_table(lookupTableArn=table_arn)['kmsKeyId'] == key

    api.update_scheduled_query(identifier=scheduled, queryLanguage='CWLI',
        queryString="fields text | filter text = 'beta'", logGroupIdentifiers=[name],
        scheduleExpression='cron(0 0 1 1 ? 2199)', executionRoleArn=query,
        destinationConfiguration=destinations)
    trigger(database)
    refreshed = next_history(api, scheduled, first['queryId'])
    assert statuses(refreshed) == {'LOOKUP_TABLE': 'COMPLETE'}, refreshed
    assert rows(api, table_arn) == [{'text': 'beta'}]
    with sqlite3.connect(database) as db:
        before = db.execute('SELECT document,body FROM logs_lookup_tables').fetchone()

    api.update_scheduled_query(identifier=scheduled, queryLanguage='CWLI',
        queryString="fields text | filter text = 'alpha'", logGroupIdentifiers=[name],
        scheduleExpression='cron(0 0 1 1 ? 2199)', executionRoleArn=query,
        destinationConfiguration=destinations)
    kms.disable_key(KeyId=key)
    trigger(database)
    failed = next_history(api, scheduled, refreshed['queryId'])
    assert statuses(failed) == {'LOOKUP_TABLE': 'FAILED'}, failed
    result = api.get_query_results(queryId=failed['queryId'])
    assert result['status'] == 'Complete'
    assert len(result['results']) == 1 and {'field': 'text', 'value': 'alpha'} in result['results'][0]
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT document,body FROM logs_lookup_tables').fetchone() == before

    kms.enable_key(KeyId=key)
    assert rows(api, table_arn) == [{'text': 'beta'}]
    trigger(database)
    recovered = next_history(api, scheduled, failed['queryId'])
    assert statuses(recovered) == {'LOOKUP_TABLE': 'COMPLETE'}, recovered
    assert rows(api, table_arn) == [{'text': 'alpha'}]
    assert api.get_lookup_table(lookupTableArn=table_arn)['kmsKeyId'] == key
    assert api.list_tags_for_resource(resourceArn=table_arn)['tags'] == {'owner': 'scheduled'}
