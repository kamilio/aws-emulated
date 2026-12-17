"""Contributor reports and metric math share immutable native contribution facts."""
import datetime as dt
import json
import time

import pytest
import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from test_logs import client as logs_client, setup
from test_logs_insights import put
from test_logs_scheduled_delivery import service
from test_cloudwatch_contributor_ingestion import definition, rule
from test_cloudwatch_alarms import state

METRICS=['UniqueContributors','MaxContributorValue','SampleCount','Sum','Minimum','Maximum','Average']


def window(base,periods=2):
    return dict(StartTime=dt.datetime.fromtimestamp(base,dt.timezone.utc),EndTime=dt.datetime.fromtimestamp(base+periods*60,dt.timezone.utc))


def query(rule,metric='Sum',id='r',**extra):
    return dict(Id=id,Expression=f'INSIGHT_RULE_METRIC({json.dumps(rule)},{json.dumps(metric)})',Period=60,**extra)


def fixture(emulator,name):
    process,endpoint,database=emulator();cw=service(endpoint,'cloudwatch');logs=logs_client(endpoint);setup(logs,name)
    base=int(time.time()//60)*60-180
    rule(cw,name,definition(name,keys=('$.host',),aggregate='Sum',value='$.amount'))
    put(logs,name,[{'host':'a','amount':5},{'host':'a','amount':5},{'host':'b','amount':9}],base*1000)
    put(logs,name,[{'host':'a','amount':1},{'host':'b','amount':5}],(base+60)*1000)
    return process,endpoint,database,cw,logs,base


def test_contributor_report_all_metrics_bucket_ordering_and_restart(emulator,name):
    process,_,_,cw,_,base=fixture(emulator,name)
    request=dict(RuleName=name,Period=60,Metrics=METRICS,**window(base))
    report=cw.get_insight_rule_report(**request)
    assert report['KeyLabels']==['$.host'] and report['AggregationStatistic']=='SUM'
    assert report['AggregateValue']==25 and report['ApproximateUniqueCount']==2
    assert [(v['Keys'],v['ApproximateAggregateValue']) for v in report['Contributors']]==[(['b'],14),(['a'],11)]
    first,second=report['MetricDatapoints']
    assert {k:first[k] for k in METRICS}==dict(zip(METRICS,[2,10,3,19,5,9,19/3]))
    assert {k:second[k] for k in METRICS}==dict(zip(METRICS,[2,5,2,6,1,5,3]))
    assert [v['ApproximateValue'] for v in report['Contributors'][0]['Datapoints']]==[9,5]
    peak=cw.get_insight_rule_report(**request,OrderBy='Maximum',MaxContributorCount=1)
    assert peak['Contributors'][0]['Keys']==['a'] and peak['AggregateValue']==25
    process.kill();process.wait(timeout=15);emulator()
    assert cw.get_insight_rule_report(**request)['MetricDatapoints']==report['MetricDatapoints']


def test_contributor_math_nested_arithmetic_and_snapshot_pagination(emulator,name):
    _,_,_,cw,logs,base=fixture(emulator,name)
    queries=[query(name,'MaxContributorValue','top',ReturnData=False),query(name,'Sum','total',ReturnData=False),
             {'Id':'share','Expression':'100 * top / total'},
             {'Id':'nested','Expression':f'2 * INSIGHT_RULE_METRIC("{name}", "Sum")','Period':60}]
    result=cw.get_metric_data(MetricDataQueries=queries,ScanBy='TimestampAscending',**window(base))['MetricDataResults']
    assert result[0]['Values']==pytest.approx([1000/19,500/6])
    assert result[1]['Values']==[38,12]
    for metric in METRICS:
        values=cw.get_metric_data(MetricDataQueries=[query(name,metric)],ScanBy='TimestampAscending',**window(base))['MetricDataResults'][0]['Values']
        expected=cw.get_insight_rule_report(RuleName=name,Metrics=[metric],Period=60,**window(base))['MetricDatapoints']
        assert values==[p[metric] for p in expected]
    paged=dict(MetricDataQueries=[query(name)],ScanBy='TimestampAscending',MaxDatapoints=1,**window(base))
    first=cw.get_metric_data(**paged)
    put(logs,name,[{'host':'late','amount':100}],(base+60)*1000+100)
    second=cw.get_metric_data(**paged,NextToken=first['NextToken'])
    assert first['MetricDataResults'][0]['Values']==[19] and second['MetricDataResults'][0]['Values']==[6]
    assert cw.get_metric_data(MetricDataQueries=[query(name)],ScanBy='TimestampAscending',**window(base))['MetricDataResults'][0]['Values']==[19,106]


def test_count_rule_high_cardinality_and_report_selection(emulator,name):
    _,endpoint,_=emulator();cw=service(endpoint,'cloudwatch');logs=logs_client(endpoint);setup(logs,name)
    base=int(time.time()//60)*60-60
    rule(cw,name,definition(name,keys=('$.host','$.zone')))
    put(logs,name,[{'host':f'h{i:04d}','zone':'a'} for i in range(2000)]+[{'host':'winner','zone':'a'}]*4,base*1000)
    report=cw.get_insight_rule_report(RuleName=name,Period=60,MaxContributorCount=100,Metrics=METRICS,**window(base,1))
    assert report['AggregationStatistic']=='COUNT' and report['ApproximateUniqueCount']==2001 and report['AggregateValue']==2004
    assert len(report['Contributors'])==100 and report['Contributors'][0]['Keys']==['winner','a']
    assert report['MetricDatapoints'][0]['Maximum']==1 and report['MetricDatapoints'][0]['MaxContributorValue']==4
    subset=cw.get_insight_rule_report(RuleName=name,Period=60,Metrics=['Sum'],**window(base,1))
    assert set(subset['MetricDatapoints'][0])=={'Timestamp','Sum'}


def test_insight_metric_alarm_and_deleted_rule_does_not_block_others(emulator,name):
    _,endpoint,_=emulator();cw=service(endpoint,'cloudwatch');logs=logs_client(endpoint);setup(logs,name)
    base=int(time.time()//60)*60-60
    rule(cw,name,definition(name,keys=('$.host',)))
    cw.put_metric_alarm(AlarmName=name,Metrics=[query(name)],EvaluationPeriods=1,Threshold=1,ComparisonOperator='GreaterThanThreshold',TreatMissingData='missing')
    cw.put_metric_alarm(AlarmName=name+'-other',Namespace='Independent',MetricName='Value',Statistic='Maximum',Period=60,EvaluationPeriods=1,Threshold=1,ComparisonOperator='GreaterThanThreshold',TreatMissingData='missing')
    put(logs,name,[{'host':'a'},{'host':'a'}],base*1000)
    state(cw,'ALARM',name)
    cw.delete_insight_rules(RuleNames=[name])
    cw.put_metric_data(Namespace='Independent',MetricData=[{'MetricName':'Value','Value':9,'Timestamp':dt.datetime.fromtimestamp(base,dt.timezone.utc)}])
    state(cw,'INSUFFICIENT_DATA',name);state(cw,'ALARM',name+'-other')


@pytest.mark.parametrize('extra',[{'Period':0},{'MaxContributorCount':0},{'MaxContributorCount':101},{'OrderBy':'Minimum'},{'Metrics':['bad']}])
def test_report_validation(emulator,name,extra):
    _,endpoint,_,_,_,base=fixture(emulator,name)
    cw=boto3.client("cloudwatch",endpoint_url=endpoint,region_name="us-east-1",aws_access_key_id="test",aws_secret_access_key="test",config=Config(parameter_validation=False,retries={"max_attempts":0}))
    request=dict(RuleName=name,Period=60,**window(base));request.update(extra)
    with pytest.raises(ClientError):cw.get_insight_rule_report(**request)


@pytest.mark.parametrize('expression',['INSIGHT_RULE_METRIC("r", "Bad")','INSIGHT_RULE_METRIC(r, "Sum")','INSIGHT_RULE_METRIC("r")','INSIGHT_RULE_METRIC("r", "Sum", 3)'])
def test_insight_metric_expression_validation(emulator,expression):
    _,endpoint,_=emulator();cw=service(endpoint,'cloudwatch')
    with pytest.raises(ClientError):cw.get_metric_data(MetricDataQueries=[{'Id':'a','Expression':expression}],**window(int(time.time())-120))


def test_ordinary_metric_legacy_pagination_token_without_insight_watermark(emulator):
    import base64
    _,endpoint,_=emulator();cw=service(endpoint,'cloudwatch');base=int(time.time()//60)*60-180
    cw.put_metric_data(Namespace='LegacyToken',MetricData=[{'MetricName':'Value','Value':i+1,'Timestamp':dt.datetime.fromtimestamp(base+i*60,dt.timezone.utc)} for i in range(2)])
    request=dict(MetricDataQueries=[{'Id':'m','MetricStat':{'Metric':{'Namespace':'LegacyToken','MetricName':'Value'},'Period':60,'Stat':'Sum'}}],MaxDatapoints=1,ScanBy='TimestampAscending',**window(base))
    first=cw.get_metric_data(**request)
    token=first['NextToken'];legacy=json.loads(base64.urlsafe_b64decode(token+'='*(-len(token)%4)))
    legacy.pop('insightWatermark',None)
    token=base64.urlsafe_b64encode(json.dumps(legacy).encode()).decode().rstrip('=')
    second=cw.get_metric_data(**request,NextToken=token)
    assert first['MetricDataResults'][0]['Values']==[1] and second['MetricDataResults'][0]['Values']==[2]
