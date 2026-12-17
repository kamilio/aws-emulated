"""Typed source discovery follows ingestion tags and transformed event schemas."""
import json
import sqlite3

import pytest
from botocore.exceptions import ClientError
from test_logs import client
from test_logs_insights import put


def setup(api,name,source='poe',kind='backend',**kwargs):
    tags={'cw:datasource:name':source,'cw:datasource:type':kind} if source else {}
    api.create_log_group(logGroupName=name,tags=tags,**kwargs)
    api.create_log_stream(logGroupName=name,logStreamName='app')


def fields(api,source='poe',kind='backend'):
    return {v['logFieldName']:v['logFieldType'] for v in api.get_log_fields(dataSourceName=source,dataSourceType=kind)['logFields']}


def test_source_schema_nested_types_arrays_timestamp_fields_and_restart(emulator,name):
    process,endpoint,state=emulator();api=client(endpoint);setup(api,name)
    assert fields(api)=={}
    events=[{'request':'r1','count':1,'ok':True,'optional':None,'nested':{'duration':1},'rows':[{'id':1}],'values':[],'@timestamp':'user-value'},
            {'count':1.5,'optional':'present','nested':{'duration':2.5,'name':'worker'},'rows':[{'id':2,'ok':True}],'values':[1,2.5]}]
    put(api,name,events)
    result=fields(api)
    assert result['count']=={'type':'double'} and result['ok']=={'type':'boolean'}
    assert result['optional']=={'type':'string'} and result['@timestamp']=={'type':'timestamp'}
    assert result['@ingestionTime']=={'type':'timestamp'} and result['@@timestamp']=={'type':'string'}
    assert result['values']=={'type':'array','element':{'type':'double'}}
    assert {v['logFieldName']:v['logFieldType'] for v in result['nested']['fields']}=={'duration':{'type':'double'},'name':{'type':'string'}}
    assert result['rows']['element']['type']=='object'
    assert {'@data_source_name','@data_source_type','@data_format','@message','@logStream'}<=result.keys()
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER unchanged_schema BEFORE UPDATE ON logs_source_schemas BEGIN SELECT RAISE(ABORT,'schema should not be rewritten'); END")
    put(api,name,events)
    with sqlite3.connect(state) as db:db.execute('DROP TRIGGER unchanged_schema')
    process.kill();process.wait(timeout=10);emulator()
    assert fields(api)==result


def test_source_transformer_retagging_aggregation_and_group_deletion(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint);setup(api,name);setup(api,name+'-other')
    api.put_transformer(logGroupIdentifier=name,transformerConfig=[{'parseJSON':{}},{'typeConverter':{'entries':[{'key':'count','type':'integer'}]}},{'addKeys':{'entries':[{'key':'stage','value':'transformed'}]}},{'deleteKeys':{'withKeys':['raw']}}])
    put(api,name,[{'count':'3','raw':'removed'}]);put(api,name+'-other',[{'other':True}])
    result=fields(api);assert result['count']=={'type':'long'} and 'stage' in result and 'raw' not in result and 'other' in result
    assert json.loads(api.get_log_events(logGroupName=name,logStreamName='app')['events'][0]['message'])['raw']=='removed'
    api.tag_log_group(logGroupName=name,tags={'cw:datasource:name':'new_source'})
    api.delete_transformer(logGroupIdentifier=name)
    put(api,name,[{'new':True}])
    assert 'new' in fields(api,'new_source') and 'stage' not in fields(api,'new_source')
    assert 'stage' in fields(api) and 'new' not in fields(api)
    api.delete_log_group(logGroupName=name)
    assert 'other' in fields(api) and 'stage' not in fields(api)
    with pytest.raises(ClientError,match='ResourceNotFoundException'):fields(api,'new_source')
    api.delete_log_group(logGroupName=name+'-other')
    with pytest.raises(ClientError,match='ResourceNotFoundException'):fields(api)


def test_source_malformed_unknown_inputs_validation_and_scope(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint);setup(api,name,source=None)
    put(api,name,['not JSON','[1,2]','{}','null'])
    result=fields(api,'Unknown','Unknown')
    assert '@message' in result and all(key.startswith('@') for key in result)
    for source in ['bad-name','Bad','_start','double__underscore','x'*65]:
        with pytest.raises(ClientError,match='InvalidParameterException'):fields(api,source)
    for source in ['aws_custom','amazon_custom','Bad','double__underscore']:
        with pytest.raises(ClientError,match='InvalidParameterException'):api.tag_log_group(logGroupName=name,tags={'cw:datasource:name':source})
    for isolated in [client(endpoint,region='eu-west-1'),client(endpoint,account='123456789012')]:
        with pytest.raises(ClientError,match='ResourceNotFoundException'):fields(isolated,'Unknown','Unknown')


def test_encrypted_source_schema_rollback_and_numeric_type_conflicts(emulator,name):
    from test_sns import client as service
    _,endpoint,state=emulator();api=client(endpoint);kms=service(endpoint,'kms')
    key=kms.create_key()['KeyMetadata']['Arn'];setup(api,name,kmsKeyId=key)
    put(api,name,[{'count':1}]);put(api,name,[{'count':'one'}])
    assert fields(api)['count']=={'type':'unknown'}
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER schema_unavailable BEFORE UPDATE ON logs_source_schemas BEGIN SELECT RAISE(ABORT,'fixture failure'); END")
    with pytest.raises(ClientError):put(api,name,[{'new':True}])
    with sqlite3.connect(state) as db:
        assert db.execute('SELECT count(*) FROM logs_events').fetchone()[0]==2
        assert all(row[0]=='' for row in db.execute('SELECT message FROM logs_events'))
        db.execute('DROP TRIGGER schema_unavailable')
    assert 'new' not in fields(api)


def test_source_field_budget_preserves_system_fields(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint);setup(api,name)
    put(api,name,[{f'field{i:03}':i for i in range(205)}])
    before=fields(api)
    assert len([key for key in before if not key.startswith('@')])==200
    assert len([key for key in before if key.startswith('@')])==10
    put(api,name,[{'later':True}])
    assert fields(api)==before
