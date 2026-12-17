"""Native experiment definition lifecycle over real hosted feature flags."""
import concurrent.futures
import json
import sqlite3

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError
from test_appconfig import client, resources


def flags(api, ids):
    app,_,profile,_=ids
    content={'version':'1','flags':{'checkout':{'name':'Checkout','attributes':{'price':{'constraints':{'type':'number'}}}}},'values':{'checkout':{'enabled':False}}}
    api.create_hosted_configuration_version(ApplicationId=app,ConfigurationProfileId=profile,Content=json.dumps(content).encode(),ContentType='application/json')


def setup(api):
    ids=resources(api,kind='AWS.AppConfig.FeatureFlags');flags(api,ids);return ids


def request(ids,name='checkout-test'):
    app,env,profile,_=ids
    return dict(ApplicationIdentifier=app,ConfigurationProfileIdentifier=profile,EnvironmentIdentifier=env,Name=name,FlagKey='checkout',AudienceRule='(eq $country "US")',Control={'Weight':1,'FlagValue':{'Enabled':False}},Treatments=[{'Weight':1,'Description':'New checkout','FlagValue':{'Enabled':True,'AttributeValues':{'price':{'NumberValue':12.5}}}}],Hypothesis='Reduce checkout time',Tags={'env':'local'})


def clean(response):return {k:v for k,v in response.items() if k!='ResponseMetadata'}


def test_definition_crud_names_tags_archive_destroy_and_restart(emulator):
    process,address,database=emulator();api=client(address);ids=setup(api)
    args=request(ids);args.update(ApplicationIdentifier='application',ConfigurationProfileIdentifier='settings',EnvironmentIdentifier='development')
    created=clean(api.create_experiment_definition(**args))
    assert created['Status']=='IDLE' and created['ApplicationId']==ids[0]
    assert created['ConfigurationProfileId']==ids[2] and created['EnvironmentId']==ids[1]
    assert created['Control']['Key']=='c' and created['Treatments'][0]['Key']=='t1'
    assert created['CreatedAt']==created['UpdatedAt']
    assert clean(api.get_experiment_definition(ApplicationIdentifier=ids[0],ExperimentDefinitionIdentifier=created['Name']))==created
    arn=f"arn:aws:appconfig:us-east-1:000000000000:application/{ids[0]}/experimentdefinition/{created['Id']}"
    assert api.list_tags_for_resource(ResourceArn=arn)['Tags']=={'env':'local'}
    api.tag_resource(ResourceArn=arn,Tags={'team':'experiments'});api.untag_resource(ResourceArn=arn,TagKeys=['env'])
    changed=clean(api.update_experiment_definition(ApplicationIdentifier=ids[0],ExperimentDefinitionIdentifier=created['Id'],Hypothesis='Improve conversion',Control={'Weight':2,'FlagValue':{'Enabled':False}}))
    assert changed['Hypothesis']=='Improve conversion' and changed['Treatments']==created['Treatments']
    assert changed['Control']['Key']=='c' and changed['CreatedAt']==created['CreatedAt'] and changed['UpdatedAt']>=created['UpdatedAt']
    process.kill();process.wait(timeout=10);emulator()
    assert clean(api.get_experiment_definition(ApplicationIdentifier=ids[0],ExperimentDefinitionIdentifier=created['Id']))==changed
    assert api.list_tags_for_resource(ResourceArn=arn)['Tags']=={'team':'experiments'}
    api.delete_experiment_definition(ApplicationIdentifier=ids[0],ExperimentDefinitionIdentifier=created['Id'])
    assert api.list_experiment_definitions()['Items']==[]
    assert api.list_experiment_definitions(Status='ARCHIVED')['Items'][0]['Id']==created['Id']
    assert api.get_experiment_definition(ApplicationIdentifier=ids[0],ExperimentDefinitionIdentifier=created['Id'])['Status']=='ARCHIVED'
    with pytest.raises(ClientError,match='ConflictException'):api.update_experiment_definition(ApplicationIdentifier=ids[0],ExperimentDefinitionIdentifier=created['Id'],Hypothesis='No')
    api.delete_experiment_definition(ApplicationIdentifier=ids[0],ExperimentDefinitionIdentifier=created['Id'],DeleteType='DESTROY')
    with pytest.raises(ClientError,match='ResourceNotFoundException'):api.get_experiment_definition(ApplicationIdentifier=ids[0],ExperimentDefinitionIdentifier=created['Id'])
    replacement=api.create_experiment_definition(**request(ids))
    assert replacement['Id']!=created['Id']
    api.delete_application(ApplicationId=ids[0])
    assert api.list_experiment_definitions()['Items']==[]
    with sqlite3.connect(database) as db:assert db.execute("SELECT count(*) FROM appconfig_resources WHERE kind='experimentdefinition'").fetchone()[0]==0


def test_definition_list_filters_pages_and_scope(emulator):
    _,address,_=emulator();api=client(address);one=setup(api);two=setup(api)
    for n in range(7):api.create_experiment_definition(**request(one if n%2 else two,f'experiment-{n}'))
    first=api.list_experiment_definitions(MaxResults=2)
    values=[v for p in api.get_paginator('list_experiment_definitions').paginate(PaginationConfig={'PageSize':2}) for v in p['Items']]
    assert len(values)==7 and len({v['Id'] for v in values})==7
    assert all('Treatments' not in v and 'AudienceRule' not in v for v in values)
    selected=api.list_experiment_definitions(ApplicationIdentifier=one[0],ConfigurationProfileIdentifier='settings',EnvironmentIdentifier='development',Status='IDLE')['Items']
    assert len(selected)==3 and all(v['ApplicationId']==one[0] for v in selected)
    assert len(api.list_experiment_definitions(ConfigurationProfileIdentifier='settings')['Items'])==7
    assert api.list_experiment_definitions(ConfigurationProfileIdentifier='missing')['Items']==[]
    for other in [client(address,account='111111111111'),client(address,region='us-west-2')]:
        assert other.list_experiment_definitions()['Items']==[]
        with pytest.raises(ClientError,match='BadRequestException'):other.list_experiment_definitions(NextToken=first['NextToken'])
        with pytest.raises(ClientError,match='ResourceNotFoundException'):other.get_experiment_definition(ApplicationIdentifier=one[0],ExperimentDefinitionIdentifier=selected[0]['Id'])
    for change in [{'Status':'IDLE'},{'ApplicationIdentifier':one[0]}]:
        with pytest.raises(ClientError,match='BadRequestException'):api.list_experiment_definitions(NextToken=first['NextToken'],**change)
    for change in [{'Status':'UNKNOWN'},{'MaxResults':51},{'NextToken':'corrupt'}]:
        with pytest.raises(ClientError,match='BadRequestException'):api.list_experiment_definitions(**change)


def test_definition_references_validation_and_failed_mutation_rollback(emulator):
    _,address,database=emulator();api=client(address);ids=setup(api)
    unchecked=boto3.client('appconfig',endpoint_url=address,aws_access_key_id='test',aws_secret_access_key='test',region_name='us-east-1',config=Config(parameter_validation=False,retries={'max_attempts':0}))
    for change in [{'Name':'AWS.reserved'},{'Name':''},{'Treatments':[]},{'AudienceRule':''},{'AudienceRule':'(not-a-rule)'},{'AudienceRule':'(eq $country)'},{'FlagKey':'missing'},{'Control':{'Weight':-1,'FlagValue':{'Enabled':False}}},{'Treatments':[{'Weight':1,'FlagValue':{'Enabled':True,'AttributeValues':{'enabled':{'BooleanValue':True}}}}]}]:
        with pytest.raises(ClientError,match='BadRequestException'):unchecked.create_experiment_definition(**dict(request(ids),**change))
    other=setup(api)
    with pytest.raises(ClientError,match='ResourceNotFoundException'):api.create_experiment_definition(**dict(request(ids),EnvironmentIdentifier=other[1]))
    freeform=resources(api)
    with pytest.raises(ClientError,match='BadRequestException'):api.create_experiment_definition(**request(freeform))
    assert api.list_experiment_definitions()['Items']==[]
    created=clean(api.create_experiment_definition(**request(ids)))
    with pytest.raises(ClientError,match='ConflictException'):api.create_experiment_definition(**request(ids))
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER refuse_experiment BEFORE UPDATE ON appconfig_resources WHEN OLD.kind='experimentdefinition' BEGIN SELECT RAISE(ABORT,'experiment update failed'); END")
    with pytest.raises(ClientError):api.update_experiment_definition(ApplicationIdentifier=ids[0],ExperimentDefinitionIdentifier=created['Id'],Hypothesis='not saved')
    assert clean(api.get_experiment_definition(ApplicationIdentifier=ids[0],ExperimentDefinitionIdentifier=created['Id']))==created
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER refuse_experiment')
    for kind in ['INVALID']:
        with pytest.raises(ClientError,match='BadRequestException'):api.delete_experiment_definition(ApplicationIdentifier=ids[0],ExperimentDefinitionIdentifier=created['Id'],DeleteType=kind)


def test_active_definition_rejects_update_archive_and_destroy(emulator):
    _,address,database=emulator();api=client(address);ids=setup(api)
    created=api.create_experiment_definition(**request(ids))
    with sqlite3.connect(database) as db:db.execute("UPDATE appconfig_resources SET document=json_set(document,'$.Status','ACTIVE') WHERE kind='experimentdefinition'")
    with pytest.raises(ClientError,match='ConflictException'):api.update_experiment_definition(ApplicationIdentifier=ids[0],ExperimentDefinitionIdentifier=created['Id'],Hypothesis='changed')
    for kind in ['ARCHIVE','DESTROY']:
        with pytest.raises(ClientError,match='ConflictException'):api.delete_experiment_definition(ApplicationIdentifier=ids[0],ExperimentDefinitionIdentifier=created['Id'],DeleteType=kind)
    assert api.list_experiment_definitions(Status='ACTIVE')['Items'][0]['Id']==created['Id']


def test_concurrent_definition_names_admit_one_resource(emulator):
    _,address,_=emulator();api=client(address);ids=setup(api)
    def create(_):
        try:api.create_experiment_definition(**request(ids));return 'ok'
        except ClientError as e:return e.response['Error']['Code']
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:results=list(pool.map(create,range(8)))
    assert results.count('ok')==1 and results.count('ConflictException')==7
    assert len(api.list_experiment_definitions()['Items'])==1


def test_treatment_updates_validate_union_values_and_preserve_keys(emulator):
    _,address,_=emulator();api=client(address);ids=setup(api)
    attributes={'price':{'constraints':{'type':'number'}},'text':{'constraints':{'type':'string'}},'boolean':{'constraints':{'type':'boolean'}},'strings':{'constraints':{'type':'array','elements':{'type':'string'}}},'numbers':{'constraints':{'type':'array','elements':{'type':'number'}}}}
    api.create_hosted_configuration_version(ApplicationId=ids[0],ConfigurationProfileId=ids[2],Content=json.dumps({'version':'1','flags':{'checkout':{'name':'Checkout','attributes':attributes}},'values':{'checkout':{'enabled':False}}}).encode(),ContentType='application/json')
    created=api.create_experiment_definition(**request(ids))
    for key,value in [('text',{'StringValue':'new'}),('price',{'NumberValue':-2.5}),('boolean',{'BooleanValue':True}),('strings',{'StringArray':['a','b']}),('numbers',{'NumberArray':[1,2.5]})]:
        updated=api.update_experiment_definition(ApplicationIdentifier=ids[0],ExperimentDefinitionIdentifier=created['Id'],Treatments=[{'Weight':2,'FlagValue':{'Enabled':True,'AttributeValues':{key:value}}},{'Weight':1,'FlagValue':{'Enabled':False}}])
        assert [v['Key'] for v in updated['Treatments']]==['t1','t2']
        assert updated['Treatments'][0]['FlagValue']['AttributeValues'][key]==value
    unchecked=boto3.client('appconfig',endpoint_url=address,aws_access_key_id='test',aws_secret_access_key='test',region_name='us-east-1',config=Config(parameter_validation=False,retries={'max_attempts':0}))
    for value in [{'StringValue':'x'*1025},{'StringArray':['x']*26},{'NumberArray':list(range(26))}]:
        with pytest.raises(ClientError,match='BadRequestException'):
            unchecked.update_experiment_definition(ApplicationIdentifier=ids[0],ExperimentDefinitionIdentifier=created['Id'],Treatments=[{'Weight':1,'FlagValue':{'Enabled':True,'AttributeValues':{key:value}}}])
    assert api.get_experiment_definition(ApplicationIdentifier=ids[0],ExperimentDefinitionIdentifier=created['Id'])['Treatments']==updated['Treatments']


def test_hosted_flag_constraints_apply_to_control_and_treatments(emulator):
    _,address,_=emulator();api=client(address);ids=setup(api)
    constraints={'price':{'constraints':{'type':'number','required':True,'minimum':10,'maximum':20}},'tier':{'constraints':{'type':'string','enum':['basic','plus']}},'country':{'constraints':{'type':'string','pattern':'^[A-Z]{2}$'}},'colors':{'constraints':{'type':'array','elements':{'type':'string','enum':['red','blue']}}}}
    hosted={'version':'1','flags':{'checkout':{'name':'Checkout','attributes':constraints}},'values':{'checkout':{'enabled':False}}}
    api.create_hosted_configuration_version(ApplicationId=ids[0],ConfigurationProfileId=ids[2],Content=json.dumps(hosted).encode(),ContentType='application/json')
    original=clean(api.create_experiment_definition(**request(ids)))
    for attributes in [None,{'price':{'StringValue':'12'}},{'price':{'NumberValue':9}},{'price':{'NumberValue':21}},{'price':{'NumberValue':12},'tier':{'StringValue':'wrong'}},{'price':{'NumberValue':12},'country':{'StringValue':'usa'}},{'price':{'NumberValue':12},'colors':{'StringArray':['red','green']}},{'price':{'NumberValue':12},'unknown':{'BooleanValue':True}}]:
        flag={'Enabled':True}
        if attributes is not None:flag['AttributeValues']=attributes
        with pytest.raises(ClientError,match='BadRequestException'):
            api.update_experiment_definition(ApplicationIdentifier=ids[0],ExperimentDefinitionIdentifier=original['Id'],Treatments=[{'Weight':1,'FlagValue':flag}])
        assert clean(api.get_experiment_definition(ApplicationIdentifier=ids[0],ExperimentDefinitionIdentifier=original['Id']))==original
    with pytest.raises(ClientError,match='BadRequestException'):
        api.update_experiment_definition(ApplicationIdentifier=ids[0],ExperimentDefinitionIdentifier=original['Id'],Control={'Weight':1,'FlagValue':{'Enabled':True}})
    valid={'price':{'NumberValue':10},'tier':{'StringValue':'plus'},'country':{'StringValue':'US'},'colors':{'StringArray':['red','blue']}}
    updated=api.update_experiment_definition(ApplicationIdentifier=ids[0],ExperimentDefinitionIdentifier=original['Id'],Treatments=[{'Weight':1,'FlagValue':{'Enabled':True,'AttributeValues':valid}}])
    assert updated['Treatments'][0]['FlagValue']['AttributeValues']==valid
    disabled=api.update_experiment_definition(ApplicationIdentifier=ids[0],ExperimentDefinitionIdentifier=original['Id'],Treatments=[{'Weight':1,'FlagValue':{'Enabled':False}}])
    assert disabled['Treatments'][0]['FlagValue']=={'Enabled':False}
