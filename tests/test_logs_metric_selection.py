"""Metric selection uses source system fields before matching or default publication."""
import json
import sqlite3

import pytest
from botocore.exceptions import ClientError

from test_logs import client, setup
from test_cloudwatch_metrics import client as metrics
from test_cloudwatch_alarms import recent
from test_logs_metrics import definition, put, points
from test_logs_discovered_metrics import pending, sample
from test_discovered_logs import services, until
from test_service_discovery import publish


@pytest.mark.parametrize('independent',[False,True],ids=['combined','independent'])
def test_selection_scope_defaults_update_restart_and_pending_history(emulator,services,tmp_path,independent):
    if independent:
        target,ce,_=services('cloudwatch');process,endpoint,db=services('logs')
        restart=lambda:services('logs')
    else:
        process,endpoint,db=emulator();ce=endpoint
        restart=emulator
    api,cw=client(endpoint),metrics(ce);setup(api,'application')
    at=int(recent().timestamp()*1000)
    criteria='@aws.account IN ["000000000000", "111122223333"] AND (@aws.region = "us-east-1" OR @aws.region = "eu-west-1")'
    config=dict(definition(defaultValue=7),fieldSelectionCriteria=criteria)
    api.put_metric_filter(**config)
    saved=api.describe_metric_filters()['metricFilters'][0]
    assert saved['fieldSelectionCriteria']==criteria
    put(api,['ERROR selected','INFO default'],at=at);sample(cw,8,2)
    for account,region,selected in [('111122223333','us-east-1',True),('000000000000','eu-west-1',True),('999999999999','us-east-1',False),('000000000000','ap-south-1',False)]:
        other=client(endpoint,account=account,region=region);setup(other,'application');other.put_metric_filter(**config)
        # Text that resembles a system field must not override the actual source.
        put(other,['ERROR @aws.account=000000000000 @aws.region=us-east-1','INFO default'],at=at)
        destination=metrics(ce,account=account,region=region)
        if selected:sample(destination,8,2)
        else:assert points(destination)==[]
        assert len(other.get_log_events(logGroupName='application',logStreamName='app')['events'])==2
    until(lambda:not pending(db))
    process.kill();process.wait(timeout=10);restart()
    assert api.describe_metric_filters()['metricFilters'][0]==saved
    denied=dict(config,fieldSelectionCriteria='@aws.region NOT IN ["us-east-1"]')
    api.put_metric_filter(**denied);put(api,['ERROR excluded','INFO excluded'],at=at)
    assert pending(db)==[];sample(cw,8,2)
    api.put_metric_filter(**dict(config,fieldSelectionCriteria=' '));put(api,['ERROR blank selects all'],at=at);sample(cw,9,3)
    api.put_metric_filter(**definition(defaultValue=7))
    assert 'fieldSelectionCriteria' not in api.describe_metric_filters()['metricFilters'][0]
    put(api,['INFO absent selects all'],at=at);sample(cw,16,4)
    if independent:
        publish(tmp_path,{'logs':endpoint})
        put(api,['ERROR already accepted'],at=at)
        assert len(pending(db))==1
        api.put_metric_filter(**denied)
        publish(tmp_path,services.endpoints)
        with sqlite3.connect(db) as sql:sql.execute('UPDATE logs_metric_pending SET available=0')
        sample(cw,17,5)
    api.delete_metric_filter(logGroupName='application',filterName='errors')
    put(api,['ERROR after deletion'],at=at)
    sample(cw,17 if independent else 16,5 if independent else 4)


@pytest.mark.parametrize('independent',[False,True],ids=['combined','independent'])
def test_invalid_selection_is_atomic_and_corrupt_saved_criteria_do_not_publish(emulator,services,independent):
    if independent:
        _,ce,_=services('cloudwatch');_,endpoint,db=services('logs')
    else:
        _,endpoint,db=emulator();ce=endpoint
    api,cw=client(endpoint),metrics(ce);setup(api,'application')
    config=dict(definition(defaultValue=7),fieldSelectionCriteria='@aws.account = "000000000000"')
    api.put_metric_filter(**config);saved=api.describe_metric_filters()['metricFilters'][0]
    for invalid in [None,1,[],{},'@aws.account == "000000000000"','@aws.region IN []','@aws.region IN ["us-east-1",]',
        '@aws.account = "000000000000" OR invalid','@aws.region = other AND invalid',
        '@aws.host = "local"','(@aws.region = "us-east-1"','@aws.region = "us-east-1")',' '*2001]:
        with pytest.raises(ClientError,match='InvalidParameterException'):
            api.put_metric_filter(**dict(config,fieldSelectionCriteria=invalid))
        assert api.describe_metric_filters()['metricFilters'][0]==saved
    with sqlite3.connect(db) as sql:
        sql.execute("UPDATE logs_metric_filters SET document=json_set(document,'$.fieldSelectionCriteria',?)",['@aws.region = "us-east-1" OR invalid'])
    put(api,['ERROR retained log','INFO no default'])
    assert len(api.get_log_events(logGroupName='application',logStreamName='app')['events'])==2
    assert points(cw)==[] and pending(db)==[]
    api.put_metric_filter(**config);put(api,['ERROR repaired'])
    sample(cw,1)


@pytest.mark.parametrize('independent',[False,True],ids=['combined','independent'])
def test_cli_selection_and_system_dimensions(emulator,services,independent):
    from test_logs_cli import cli
    if independent:
        _,ce,_=services('cloudwatch');_,endpoint,_=services('logs')
    else:
        _,endpoint,_=emulator();ce=endpoint
    api,cw=client(endpoint),metrics(ce);setup(api,'application')
    config=dict(definition(defaultValue=7),fieldSelectionCriteria='@aws.account = "000000000000" AND @aws.region = "us-east-1"',emitSystemFieldDimensions=['@aws.region'])
    cli(endpoint,'logs','put-metric-filter','--cli-input-json',json.dumps(config))
    saved=json.loads(cli(endpoint,'logs','describe-metric-filters','--log-group-name','application'))['metricFilters'][0]
    assert saved['fieldSelectionCriteria']==config['fieldSelectionCriteria']
    assert saved['emitSystemFieldDimensions']==['@aws.region']
    at=recent();put(api,['ERROR cli selected','INFO default'],at=int(at.timestamp()*1000))
    dimensions=[{'Name':'@aws.region','Value':'us-east-1'}]
    sample(cw,1,dimensions=dimensions);sample(cw,7)
    result=json.loads(cli(ce,'cloudwatch','get-metric-statistics','--namespace','Application','--metric-name','Errors',
        '--start-time',str(int(at.timestamp())-1),'--end-time',str(int(at.timestamp())+60),'--period','60',
        '--statistics','Sum','SampleCount','--dimensions',json.dumps(dimensions)))['Datapoints']
    assert len(result)==1 and result[0]['Sum']==1 and result[0]['SampleCount']==1
