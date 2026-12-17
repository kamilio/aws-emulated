"""SDK index policy lifecycle and actual ingestion-time query pruning."""
import json
import sqlite3

import pytest
from botocore.exceptions import ClientError
from test_logs import client, setup
from test_logs_insights import put, execute, start, wait, rows


def test_index_policy_ingestion_pruning_retention_and_restart(emulator,name):
    process,endpoint,state=emulator();api=client(endpoint);setup(api,name)
    put(api,name,[{'request':'wanted','number':1}])
    policy=json.dumps({'Fields':['request','number']})
    created=api.put_index_policy(logGroupIdentifier=name,policyDocument=policy)['indexPolicy']
    assert created['source']=='LOG_GROUP' and created['logGroupIdentifier'].endswith(name)
    assert api.describe_index_policies(logGroupIdentifiers=[name])['indexPolicies']==[created]
    put(api,name,[{'request':'wanted','number':1.0}]+[{'request':'other','number':2}]*300)
    response=wait(api,start(api,name,"filterIndex request = 'wanted' | fields request"))
    assert len(rows(response))==1 and response['statistics']['recordsScanned']==1
    assert len(execute(api,name,"filter request = 'wanted'"))==2
    assert len(execute(api,name,'filterIndex request IN ["wanted", "missing"] | filterIndex number = 1'))==1
    assert len(execute(api,name,"filterIndex request IN ['wanted', 'missing']"))==1
    assert execute(api,name,"filterIndex request = 'value in text'")==[]
    assert len(execute(api,name,"filterIndex @logStream = 'app'"))==302
    fields=api.describe_field_indexes(logGroupIdentifiers=[name])['fieldIndexes']
    assert {'request','number','@logStream','@aws.region','@aws.account','@source.log'} <= {v['fieldIndexName'] for v in fields}
    api.delete_index_policy(logGroupIdentifier=name)
    put(api,name,[{'request':'wanted','number':1}])
    assert len(execute(api,name,"filterIndex request = 'wanted'"))==1
    assert len(execute(api,name,"filter request = 'wanted'"))==3
    inactive=api.describe_field_indexes(logGroupIdentifiers=[name],indexCategories=['INACTIVE'])['fieldIndexes']
    assert {v['fieldIndexName'] for v in inactive}=={'request','number'}
    process.kill();process.wait(timeout=10);emulator()
    assert len(execute(api,name,"filterIndex request = 'wanted'"))==1
    with sqlite3.connect(state) as db:db.execute("UPDATE logs_index_entries SET expires=0 WHERE field='request'")
    assert execute(api,name,"filterIndex request = 'wanted'")==[]
    api.delete_log_group(logGroupName=name)
    with sqlite3.connect(state) as db:
        assert db.execute('SELECT count(*) FROM logs_index_entries').fetchone()[0]==0
        assert db.execute('SELECT count(*) FROM logs_field_indexes').fetchone()[0]==0


def test_indexes_transformations_account_fallback_and_validation(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint);setup(api,name)
    api.put_account_policy(policyName='account-index',policyType='FIELD_INDEX_POLICY',policyDocument=json.dumps({'Fields':['accountField']}))
    assert api.describe_index_policies(logGroupIdentifiers=[name])['indexPolicies'][0]['source']=='ACCOUNT'
    api.put_transformer(logGroupIdentifier=name,transformerConfig=[{'parseJSON':{}},{'addKeys':{'entries':[{'key':'indexed','value':'transformed'}]}}])
    api.put_index_policy(logGroupIdentifier=name,policyDocument=json.dumps({'FieldsV2':{'indexed':{'type':'FIELD_INDEX'}}}))
    put(api,name,[{'accountField':'a'}])
    assert len(execute(api,name,"filterIndex indexed = 'transformed'"))==1
    assert execute(api,name,"filterIndex accountField = 'a'")==[]
    api.delete_index_policy(logGroupIdentifier=name)
    put(api,name,[{'accountField':'a'}])
    assert len(execute(api,name,"filterIndex accountField = 'a'"))==1
    for policy in [{},{'Fields':[]},{'Fields':['x','x']},{'Fields':['x']*21},{'FieldsV2':{'x':{'type':'bad'}}},{'Fields':['x'],'extra':True}]:
        with pytest.raises(ClientError,match='InvalidParameterException'):
            api.put_index_policy(logGroupIdentifier=name,policyDocument=json.dumps(policy))
    with pytest.raises(ClientError):api.put_index_policy(logGroupIdentifier=name,policyDocument=json.dumps({'FieldsV2':{'x':{'type':'FACET'}}}))
    with pytest.raises(ClientError):api.describe_index_policies(logGroupIdentifiers=[name,name])
    with pytest.raises(ClientError):api.describe_field_indexes(logGroupIdentifiers=[name],indexCategories=['wrong'])
    api.create_log_group(logGroupName=name+'-cold',logGroupClass='INFREQUENT_ACCESS')
    with pytest.raises(ClientError,match='InvalidParameterException'):
        api.put_index_policy(logGroupIdentifier=name+'-cold',policyDocument=json.dumps({'Fields':['x']}))


def test_encrypted_index_values_and_atomic_ingestion(emulator,name):
    from test_sns import client as service
    _,endpoint,state=emulator();api=client(endpoint);kms=service(endpoint,'kms')
    key=kms.create_key()['KeyMetadata']['Arn']
    api.create_log_group(logGroupName=name,kmsKeyId=key)
    api.create_log_stream(logGroupName=name,logStreamName='app')
    api.put_index_policy(logGroupIdentifier=name,policyDocument=json.dumps({'Fields':['customer']}))
    put(api,name,[{'customer':'unique-customer-value'}])
    assert len(execute(api,name,"filterIndex customer = 'unique-customer-value'"))==1
    with sqlite3.connect(state) as db:
        stored=db.execute("SELECT value FROM logs_index_entries WHERE field='customer'").fetchone()[0]
        assert stored!='unique-customer-value' and len(stored)==64
        db.execute("CREATE TRIGGER index_unavailable BEFORE INSERT ON logs_index_entries BEGIN SELECT RAISE(ABORT,'fixture write failure'); END")
    with pytest.raises(ClientError):put(api,name,[{'customer':'failed'}])
    with sqlite3.connect(state) as db:
        assert db.execute('SELECT count(*) FROM logs_events').fetchone()[0]==1
        db.execute('DROP TRIGGER index_unavailable')
    assert execute(api,name,"filterIndex customer = 'failed'")==[]


def test_retention_removes_indexed_events_before_query(emulator, name):
    import time

    _, endpoint, state = emulator()
    api = client(endpoint)
    setup(api, name)
    api.put_index_policy(logGroupIdentifier=name, policyDocument=json.dumps({'Fields': ['job']}))
    now = int(time.time())
    put(api, name, [{'job': 'expired'}] * 200, start=(now - 2 * 86400) * 1000)
    put(api, name, [{'job': 'current'}])
    query = "filterIndex job IN ['expired', 'current'] | fields job"
    assert len(rows(wait(api, start(api, name, query, startTime=now - 3 * 86400)))) == 201
    api.put_retention_policy(logGroupName=name, retentionInDays=1)
    result = wait(api, start(api, name, query, startTime=now - 3 * 86400))
    assert [row['job'] for row in rows(result)] == ['current']
    assert result['statistics']['recordsScanned'] == 1
    with sqlite3.connect(state) as db:
        assert db.execute("SELECT count(*) FROM logs_index_entries WHERE field='job'").fetchone()[0] == 1
