"""Account deletion protection follows native legacy and token-based reads."""
import sqlite3
import time

import pytest
import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from test_appconfig import client, resources, upload, deploy, retrieve
from test_appconfigdata import data_client, start, poll


def clean(response):return {k:v for k,v in response.items() if k!='ResponseMetadata'}


def age(database, **values):
    with sqlite3.connect(database) as db:
        for key,seconds in values.items():
            assert key in ['created','last_read']
            db.execute(f'UPDATE appconfig_resource_activity SET {key}=?',(time.time()-seconds,))


def active(api):
    ids=resources(api);upload(api,ids[0],ids[2],b'local configuration');deploy(api,*ids,1)
    return ids


def test_account_settings_partial_updates_validation_isolation_and_restart(emulator):
    process,address,database=emulator();api=client(address)
    defaults=clean(api.get_account_settings())
    assert defaults=={'DeletionProtection':{'Enabled':False,'ProtectionPeriodInMinutes':60},'VendedMetrics':{'Enabled':False}}
    assert clean(api.update_account_settings(DeletionProtection={'Enabled':True}))['DeletionProtection']=={'Enabled':True,'ProtectionPeriodInMinutes':60}
    saved=clean(api.update_account_settings(DeletionProtection={'ProtectionPeriodInMinutes':15},VendedMetrics={'Enabled':False}))
    assert saved['DeletionProtection']=={'Enabled':True,'ProtectionPeriodInMinutes':15}
    unchecked=boto3.client('appconfig',endpoint_url=address,aws_access_key_id='test',aws_secret_access_key='test',region_name='us-east-1',config=Config(parameter_validation=False,retries={'max_attempts':0}))
    for args in [{'DeletionProtection':{'ProtectionPeriodInMinutes':14}},{'DeletionProtection':{'ProtectionPeriodInMinutes':1441}}]:
        with pytest.raises(ClientError,match='BadRequestException'):unchecked.update_account_settings(**args)
    with pytest.raises(ClientError,match='NotImplemented'):
        api.update_account_settings(DeletionProtection={'Enabled':False},VendedMetrics={'Enabled':True})
    assert clean(api.get_account_settings())==saved
    for other in [client(address,account='111111111111'),client(address,region='us-west-2')]:
        assert clean(other.get_account_settings())==defaults
        other.update_account_settings(DeletionProtection={'ProtectionPeriodInMinutes':1440})
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER refuse_settings BEFORE UPDATE ON appconfig_account_settings BEGIN SELECT RAISE(ABORT,'settings failure'); END")
    with pytest.raises(ClientError):api.update_account_settings(DeletionProtection={'Enabled':False})
    assert clean(api.get_account_settings())==saved
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER refuse_settings')
    process.kill();process.wait(timeout=10);emulator()
    assert clean(api.get_account_settings())==saved


def test_legacy_reads_apply_bypass_and_new_resource_grace_period(emulator):
    _,address,database=emulator();api=client(address);app,env,profile,_=active(api)
    assert retrieve(api,app,env,profile)['Content'].read()==b'local configuration'
    # APPLY ignores account-disabled default and the first-hour grace period.
    for method,args in [(api.delete_environment,{'EnvironmentId':env}),(api.delete_configuration_profile,{'ConfigurationProfileId':profile})]:
        with pytest.raises(ClientError,match='BadRequestException'):
            method(ApplicationId=app,DeletionProtectionCheck='APPLY',**args)
        with pytest.raises(ClientError,match='BadRequestException'):
            method(ApplicationId=app,DeletionProtectionCheck='INVALID',**args)
    api.update_account_settings(DeletionProtection={'Enabled':True})
    api.delete_environment(ApplicationId=app,EnvironmentId=env) # New resources are exempt.
    api.delete_configuration_profile(ApplicationId=app,ConfigurationProfileId=profile,DeletionProtectionCheck='BYPASS')
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM appconfig_resource_activity').fetchone()[0]==0


def test_legacy_cached_reads_expiry_and_changed_account_period(emulator):
    _,address,database=emulator();api=client(address);app,env,profile,_=active(api)
    api.update_account_settings(DeletionProtection={'Enabled':True})
    age(database,created=7200)
    assert retrieve(api,app,env,profile,ClientConfigurationVersion='1')['ResponseMetadata']['HTTPStatusCode']==204
    with pytest.raises(ClientError,match='BadRequestException'):api.delete_environment(ApplicationId=app,EnvironmentId=env)
    age(database,last_read=16*60)
    with pytest.raises(ClientError,match='BadRequestException'):api.delete_configuration_profile(ApplicationId=app,ConfigurationProfileId=profile)
    api.update_account_settings(DeletionProtection={'ProtectionPeriodInMinutes':15})
    api.delete_environment(ApplicationId=app,EnvironmentId=env)
    api.delete_configuration_profile(ApplicationId=app,ConfigurationProfileId=profile)


def test_configuration_data_reads_persist_protection_but_sessions_alone_do_not(emulator):
    process,address,database=emulator();api=client(address);data=data_client(address)
    ids=resources(api);token=start(data,ids)
    api.delete_environment(ApplicationId=ids[0],EnvironmentId=ids[1],DeletionProtectionCheck='APPLY')
    ids=active(api);token=start(data,ids);response,content=poll(data,token)
    assert content==b'local configuration'
    api.update_account_settings(DeletionProtection={'Enabled':True})
    age(database,created=7200,last_read=7200)
    response,content=poll(data,response['NextPollConfigurationToken'])
    assert content==b'' # Unchanged data still refreshes activity.
    process.kill();process.wait(timeout=10);emulator()
    for method,args in [(api.delete_environment,{'EnvironmentId':ids[1]}),(api.delete_configuration_profile,{'ConfigurationProfileId':ids[2]})]:
        with pytest.raises(ClientError,match='BadRequestException'):method(ApplicationId=ids[0],**args)
    api.update_account_settings(DeletionProtection={'Enabled':False})
    api.delete_environment(ApplicationId=ids[0],EnvironmentId=ids[1])
    api.delete_configuration_profile(ApplicationId=ids[0],ConfigurationProfileId=ids[2])


def test_missing_creation_metadata_and_experiments_are_explicit(emulator):
    _,address,database=emulator();api=client(address);app,env,profile,_=active(api)
    with sqlite3.connect(database) as db:db.execute('DELETE FROM appconfig_resource_activity')
    retrieve(api,app,env,profile)['Content'].read()
    api.update_account_settings(DeletionProtection={'Enabled':True})
    with pytest.raises(ClientError,match='BadRequestException'):api.delete_environment(ApplicationId=app,EnvironmentId=env)
    with pytest.raises(ClientError,match='NotImplemented'):api.list_experiment_definitions(ApplicationIdentifier=app)
