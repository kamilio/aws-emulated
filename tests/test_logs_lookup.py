"""Lookup CSV uploads and query-result replacements share durable scoped tables."""
import csv
import io
import json
import os
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError

from test_logs import client


def start(emulator):
    return emulator(executable=os.environ.get('AWS_MOCK_BINARY'))


def test_lookup_lifecycle_csv_metadata_tags_scoping_and_restart(emulator):
    process, endpoint, _ = start(emulator)
    api = client(endpoint)
    # Ordinary RFC-style quotes and embedded newlines round-trip exactly.
    body = 'id,label\r\n1,"café, ""quoted""\nnext"\r\n'
    created = api.create_lookup_table(lookupTableName='users', description='Users', tableBody=body, tags={'team': 'local'})
    arn = created['lookupTableArn']
    assert arn.endswith(':lookup-table:users')
    table = api.get_lookup_table(lookupTableArn=arn)
    assert table['tableBody'] == body and table['sizeBytes'] == len(body.encode())
    assert table['description'] == 'Users'
    summary = api.describe_lookup_tables()['lookupTables'][0]
    assert summary['tableFields'] == ['id', 'label'] and summary['recordsCount'] == 1
    assert 'tableBody' not in summary and 'tags' not in summary
    assert summary['lastUpdatedTime'] >= created['createdAt']
    api.tag_resource(resourceArn=arn, tags={'owner': 'developer'})
    api.untag_resource(resourceArn=arn, tagKeys=['team'])
    assert api.list_tags_for_resource(resourceArn=arn)['tags'] == {'owner': 'developer'}
    with pytest.raises(ClientError, match='ResourceAlreadyExistsException'):
        api.create_lookup_table(lookupTableName='users', tableBody='id\n2\n')
    for other in [client(endpoint, account='111122223333'), client(endpoint, region='eu-west-1')]:
        assert other.describe_lookup_tables()['lookupTables'] == []
        with pytest.raises(ClientError, match='ResourceNotFoundException'):
            other.get_lookup_table(lookupTableArn=arn)
    with pytest.raises(ClientError, match='InvalidParameterException'):
        api.update_lookup_table(lookupTableArn=arn, description='must not publish', tableBody='id,label\n1,2,3\n')
    assert api.get_lookup_table(lookupTableArn=arn)['description'] == 'Users'
    assert api.get_lookup_table(lookupTableArn=arn)['tableBody'] == body
    changed = api.update_lookup_table(lookupTableArn=arn, description='Replaced', tableBody='key,value\nnew,last\n', kmsKeyId='')
    assert changed['lastUpdatedTime'] >= created['createdAt']
    process.kill(); process.wait(timeout=15); start(emulator)
    assert api.get_lookup_table(lookupTableArn=arn)['tableBody'] == 'key,value\nnew,last\n'
    assert api.list_tags_for_resource(resourceArn=arn)['tags'] == {'owner': 'developer'}
    api.delete_lookup_table(lookupTableArn=arn)
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        api.get_lookup_table(lookupTableArn=arn)


def test_lookup_listing_prefix_tokens_and_quota(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    for name in ['a_0', 'ab_0', 'a_1']:
        api.create_lookup_table(lookupTableName=name, tableBody='key\n')
    first = api.describe_lookup_tables(lookupTableNamePrefix='a_', maxResults=1)
    assert [t['lookupTableName'] for t in first['lookupTables']] == ['a_0']
    second = api.describe_lookup_tables(lookupTableNamePrefix='a_', maxResults=100, nextToken=first['nextToken'])
    assert [t['lookupTableName'] for t in second['lookupTables']] == ['a_1']
    assert second['lookupTables'][0]['recordsCount'] == 0
    with pytest.raises(ClientError, match='InvalidParameterException'):
        api.describe_lookup_tables(lookupTableNamePrefix='ab', nextToken=first['nextToken'])
    for i in range(97):
        api.create_lookup_table(lookupTableName=f'table_{i}', tableBody='key\n')
    with pytest.raises(ClientError, match='LimitExceededException'):
        api.create_lookup_table(lookupTableName='overflow', tableBody='key\n')
    arn = first['lookupTables'][0]['lookupTableArn']
    api.update_lookup_table(lookupTableArn=arn, tableBody='key\nworks\n')
    api.delete_lookup_table(lookupTableArn=arn)
    api.create_lookup_table(lookupTableName='freed_slot', tableBody='key\n')


@pytest.mark.parametrize('body', ['', '\n', 'id,id\n1,2\n', ',id\n1,2\n', 'id,name\n1\n', 'id\n1,2\n'])
def test_invalid_lookup_csv_is_atomic(emulator, body):
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    with pytest.raises(ClientError, match='InvalidParameterException'):
        api.create_lookup_table(lookupTableName='invalid', tableBody=body)
    assert api.describe_lookup_tables()['lookupTables'] == []


def test_lookup_ten_mib_limit_counts_csv_bytes_not_json_request(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    maximum = 10 * 1024 * 1024
    body = 'v\n"' + '""' * ((maximum-6)//2) + 'a"\n'
    assert len(body.encode()) == maximum
    arn = api.create_lookup_table(lookupTableName='boundary', tableBody=body)['lookupTableArn']
    assert api.get_lookup_table(lookupTableArn=arn)['sizeBytes'] == maximum
    with pytest.raises(ClientError, match='InvalidParameterException'):
        api.update_lookup_table(lookupTableArn=arn, tableBody=body+'\n')
    assert api.describe_lookup_tables()['lookupTables'][0]['sizeBytes'] == maximum


def seed_query(state, identifier, status, rows, account, region='us-east-1'):
    clock = int(time.time()*1000)
    with sqlite3.connect(state) as db:
        db.execute('INSERT INTO logs_queries(id,account,region,created,expires,status,request,statistics) VALUES(?,?,?,?,?,?,?,?)',
                   (identifier, account, region, clock, clock+3600000, status, '{}', '{}'))
        for position, row in enumerate(rows):
            db.execute('INSERT INTO logs_query_results(query_id,position,document) VALUES(?,?,?)', (identifier,position,json.dumps(row)))


def test_completed_cancelled_query_sources_union_fields_and_failed_refresh(emulator):
    _, endpoint, state = start(emulator)
    api = client(endpoint)
    arn = api.create_lookup_table(lookupTableName='query_results', tableBody='id,name\nold,value\n')['lookupTableArn']
    account = arn.split(':')[4]
    rows = [[{'field': '@ptr', 'value': 'console-pointer'}, {'field': 'id', 'value': '1'}, {'field': 'label', 'value': 'comma,quote"\nline'}],
            [{'field': 'id', 'value': '2'}, {'field': 'extra', 'value': 'later'}]]
    for status in ['Complete', 'Cancelled']:
        seed_query(state,status,status,rows,account)
        api.update_lookup_table(lookupTableArn=arn, queryId=status)
        body = api.get_lookup_table(lookupTableArn=arn)['tableBody']
        assert list(csv.DictReader(io.StringIO(body))) == [
            {'id':'1','label':'comma,quote"\nline','extra':''}, {'id':'2','label':'','extra':'later'}]
    seed_query(state,'empty','Complete',[],account)
    with pytest.raises(ClientError, match='no columns'):
        api.update_lookup_table(lookupTableArn=arn, queryId='empty')
    assert api.get_lookup_table(lookupTableArn=arn)['tableBody'] == body
    seed_query(state,'failed','Failed',rows,account)
    with pytest.raises(ClientError, match='completed or cancelled'):
        api.update_lookup_table(lookupTableArn=arn, queryId='failed')
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        client(endpoint, account='111122223333').create_lookup_table(lookupTableName='cross_account', queryId='Complete')


def test_lookup_source_selection_name_and_kms_validation(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    for fields in [{}, {'tableBody':'id\n','queryId':'query'}, {'tableBody':'id\n','kmsKeyId':'arn:aws:kms:us-east-1:123456789012:key/example'}]:
        with pytest.raises(ClientError):
            api.create_lookup_table(lookupTableName='invalid', **fields)
    with pytest.raises(ClientError, match='InvalidParameterException'):
        api.create_lookup_table(lookupTableName='contains-hyphen', tableBody='id\n')
    assert api.describe_lookup_tables()['lookupTables'] == []


def test_lookup_created_from_real_insights_query(emulator):
    from test_logs import setup
    from test_logs_insights import put, start as query, wait
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    setup(api, '/lookup/source')
    put(api, '/lookup/source', [{'id':'u1','name':'Alice'}, {'id':'u2','name':'Bob'}])
    identifier = query(api, '/lookup/source', 'fields id, name | sort id asc')
    wait(api, identifier)
    arn = api.create_lookup_table(lookupTableName='from_query', queryId=identifier)['lookupTableArn']
    table = api.get_lookup_table(lookupTableArn=arn)
    assert list(csv.DictReader(io.StringIO(table['tableBody']))) == [{'id':'u1','name':'Alice'}, {'id':'u2','name':'Bob'}]
