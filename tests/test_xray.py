import datetime
import json
import os
import sqlite3
import time
import uuid

import boto3
import pytest
import requests
from botocore.config import Config
from botocore.exceptions import ClientError


def client(endpoint,account='test',region='us-east-1'):
    return boto3.client('xray',endpoint_url=endpoint,aws_access_key_id=account,aws_secret_access_key='test',region_name=region,config=Config(retries={'max_attempts':0},read_timeout=20))


@pytest.fixture
def xray(emulator):
    process,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_XRAY_BINARY'))
    return process,client(endpoint),database


def segment(name='orders',**options):
    start=int(time.time())
    return {'trace_id':f'1-{start:08x}-{uuid.uuid4().hex[:24]}','id':uuid.uuid4().hex[:16],'name':name,'start_time':start,'end_time':start+1.5,**options}


def put(api,*documents):
    return api.put_trace_segments(TraceSegmentDocuments=[v if isinstance(v,str) else json.dumps(v) for v in documents])['UnprocessedTraceSegments']


def window():return {'StartTime':time.time()-120,'EndTime':time.time()+120}


def summaries(api,**kwargs):
    return [item for page in api.get_paginator('get_trace_summaries').paginate(**kwargs) for item in page['TraceSummaries']]


def rule(name='application',**options):
    return {'RuleName':name,'ResourceARN':'*','Priority':10,'FixedRate':0.25,'ReservoirSize':3,'ServiceName':'orders','ServiceType':'*','Host':'*','HTTPMethod':'*','URLPath':'/*','Version':1,**options}


def error(code,call,**kwargs):
    with pytest.raises(ClientError) as caught:call(**kwargs)
    assert caught.value.response['Error']['Code']==code,caught.value


def test_segments_preserve_bytes_replace_in_progress_and_scope(xray,emulator):
    process,api,_=xray
    node=segment(in_progress=True,metadata={'arbitrary':{'hello':'雪'}});del node['end_time']
    raw=json.dumps(node,indent=2,ensure_ascii=False)
    assert put(api,raw)==[]
    saved=api.batch_get_traces(TraceIds=[node['trace_id']])['Traces'][0]
    assert saved['Duration']==0 and saved['Segments']==[{'Id':node['id'],'Document':raw}]
    node.update(end_time=node['start_time']+2.5,in_progress=False,fault=True)
    assert put(api,node)==[]
    node['fault']=False;raw=json.dumps(node,separators=(',',':'))
    assert put(api,raw)==[]
    for other in [client(api.meta.endpoint_url,region='us-west-2'),client(api.meta.endpoint_url,account='111122223333')]:
        result=other.batch_get_traces(TraceIds=[node['trace_id']]);assert result['Traces']==[] and result['UnprocessedTraceIds']==[]
    process.kill();process.wait(timeout=10);emulator(executable=os.environ.get('AWS_MOCK_XRAY_BINARY'))
    saved=api.batch_get_traces(TraceIds=[node['trace_id']])['Traces'][0]
    assert saved['Duration']==2.5 and saved['Segments']==[{'Id':node['id'],'Document':raw}]
    assert not summaries(api,**window())[0]['HasFault']
    assert api.batch_get_traces(TraceIds=[])['Traces']==[]


def test_segment_batch_partial_rejection_and_failed_write_rollback(xray):
    _,api,database=xray
    good=segment();bad=segment(end_time=0)
    rejected=put(api,good,'not json',bad,segment(id='invalid'),segment(metadata={'oversized':'x'*65536}))
    assert len(rejected)==4 and all(v['ErrorCode']=='InvalidSegment' for v in rejected)
    assert api.batch_get_traces(TraceIds=[good['trace_id']])['Traces']
    assert api.batch_get_traces(TraceIds=[bad['trace_id']])['Traces']==[]
    error('InvalidRequestException',api.put_trace_segments,TraceSegmentDocuments=['{}']*101)
    error('InvalidRequestException',api.batch_get_traces,TraceIds=[good['trace_id']]*6)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_segment BEFORE INSERT ON xray_segments BEGIN SELECT RAISE(FAIL,'injected write failure'); END")
    another=segment()
    with pytest.raises(ClientError):put(api,another)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM xray_traces WHERE id=?',(another['trace_id'],)).fetchone()[0]==0
        db.execute('DROP TRIGGER reject_segment')


def test_nested_graphs_filters_annotations_and_replacement(xray):
    _,api,_=xray
    start=int(time.time());root=segment(start_time=start,http={'request':{'method':'GET','url':'https://app.local/orders'},'response':{'status':200}},annotations={'environment':'dev','price':2.5,'enabled':True,'bad':[]})
    child={'id':'0123456789abcdef','name':'payments','start_time':start+.25,'end_time':start+.5,'error':True,'throttle':True}
    child['subsegments']=[{'id':'fedcba9876543210','name':'stale-backend','start_time':start+.3,'end_time':start+.4}]
    root['subsegments']=[child]
    assert put(api,root)==[]
    del child['subsegments']
    # Independently submitted subsegments supersede embedded copies.
    child.update(trace_id=root['trace_id'],parent_id=root['id'],fault=True)
    assert put(api,child)==[]
    found=summaries(api,**window(),FilterExpression='service("payments") AND fault AND annotation.price >= 2 AND annotation.enabled = true AND NOT (duration < 1 OR http.status != 200)')
    assert len(found)==1
    item=found[0];assert item['EntryPoint']['Name']=='orders' and item['Http']['HttpURL']=='https://app.local/orders'
    assert item['Annotations']=={'environment':[{'AnnotationValue':{'StringValue':'dev'}}],'price':[{'AnnotationValue':{'NumberValue':2.5}}],'enabled':[{'AnnotationValue':{'BooleanValue':True}}]}
    assert summaries(api,**window(),FilterExpression='ok')==[]
    graph=api.get_trace_graph(TraceIds=[root['trace_id']])['Services'];by_name={v['Name']:v for v in graph}
    assert set(by_name)=={'orders','payments'}
    orders=by_name['orders'];payments=by_name['payments']
    assert orders['Type']=='client' and orders['SummaryStatistics']['TotalCount']==1
    assert payments['State']=='fault' and payments['SummaryStatistics']['TotalCount']==1
    assert payments['SummaryStatistics']['FaultStatistics']['TotalCount']==1
    assert payments['SummaryStatistics']['ErrorStatistics']['TotalCount']==0
    assert orders['Edges'][0]['ReferenceId']==payments['ReferenceId']
    assert orders['Edges'][0]['SummaryStatistics']['TotalResponseTime']==.25
    assert payments['DurationHistogram'][-1]['Count']==1
    assert api.get_service_graph(**window())['Services']==graph
    child.update(fault=False,error=False,throttle=False);root['subsegments']=[child]
    assert put(api,root,child)==[]
    assert len(summaries(api,**window(),FilterExpression='ok AND !fault AND annotation.environment = "dev"'))==1


@pytest.mark.parametrize('expression',['!', 'service("unfinished)', 'duration > NaN','haserror','duration > 1 garbage','annotation. = 1','(' * 70+'ok'+')'*70])
def test_bad_filters_fail_even_without_traces(xray,expression):
    _,api,_=xray
    error('InvalidRequestException',api.get_trace_summaries,**window(),FilterExpression=expression)


def test_summary_pagination_is_scoped_and_stable_when_new_traces_arrive(xray):
    _,api,_=xray
    nodes=[segment(start_time=int(time.time())+i*.001) for i in range(105)]
    assert put(api,*nodes[:100])==[] and put(api,*nodes[100:])==[]
    bounds=window();page=api.get_trace_summaries(**bounds)
    assert len(page['TraceSummaries'])==100 and page['TracesProcessedCount']==105
    token=page['NextToken'];new=segment(start_time=int(time.time())+1,end_time=time.time()+2)
    assert put(api,new)==[]
    last=api.get_trace_summaries(**bounds,NextToken=token)
    assert len(last['TraceSummaries'])==5 and 'NextToken' not in last
    assert {v['Id'] for v in page['TraceSummaries']+last['TraceSummaries']}=={v['trace_id'] for v in nodes}
    error('InvalidRequestException',api.get_trace_summaries,**bounds,NextToken=token,FilterExpression='ok')
    other=client(api.meta.endpoint_url,region='us-west-2')
    error('InvalidRequestException',other.get_trace_summaries,**bounds,NextToken=token)
    error('InvalidRequestException',api.get_trace_summaries,StartTime=1,EndTime=1)


def test_sampling_rules_targets_tags_scope_and_restart(xray,emulator):
    process,api,_=xray
    default=api.get_sampling_rules()['SamplingRuleRecords'][0]['SamplingRule']
    assert default['RuleName']=='Default' and default['ResourceARN']=='*'
    assert default['Priority']==10000 and default['FixedRate']==.05
    created=api.create_sampling_rule(SamplingRule=rule(),Tags=[{'Key':'team','Value':'runtime'}])['SamplingRuleRecord']
    arn=created['SamplingRule']['RuleARN']
    api.tag_resource(ResourceARN=arn,Tags=[{'Key':'environment','Value':'local'}])
    api.untag_resource(ResourceARN=arn,TagKeys=['team'])
    assert api.list_tags_for_resource(ResourceARN=arn)['Tags']==[{'Key':'environment','Value':'local'}]
    updated=api.update_sampling_rule(SamplingRuleUpdate={'RuleARN':arn,'FixedRate':.75,'ReservoirSize':0,'ResourceARN':'arn:aws:lambda:us-east-1:000000000000:function:orders','Attributes':{'environment':'local'}})['SamplingRuleRecord']
    assert updated['SamplingRule']['FixedRate']==.75 and updated['SamplingRule']['ResourceARN'].endswith(':orders')
    assert updated['CreatedAt']==created['CreatedAt']
    reports=[{'RuleName':name,'ClientID':'0123456789abcdef01234567','Timestamp':time.time(),'RequestCount':20,'SampledCount':2,'BorrowCount':1} for name in ['application','Default','missing']]
    targets=api.get_sampling_targets(SamplingStatisticsDocuments=reports)
    assert [v['RuleName'] for v in targets['SamplingTargetDocuments']]==['application','Default']
    assert targets['SamplingTargetDocuments'][0]['ReservoirQuota']==0
    assert targets['UnprocessedStatistics'][0]['ErrorCode']=='RuleNotFound'
    assert targets['SamplingTargetDocuments'][0]['ReservoirQuotaTTL'].timestamp()>time.time()
    for other in [client(api.meta.endpoint_url,region='us-west-2'),client(api.meta.endpoint_url,account='111122223333')]:
        assert len(other.get_sampling_rules()['SamplingRuleRecords'])==1
        error('InvalidRequestException',other.update_sampling_rule,SamplingRuleUpdate={'RuleARN':arn,'FixedRate':.1})
        error('ResourceNotFoundException',other.list_tags_for_resource,ResourceARN=arn)
    process.kill();process.wait(timeout=10);emulator(executable=os.environ.get('AWS_MOCK_XRAY_BINARY'))
    assert api.get_sampling_rules()['SamplingRuleRecords'][0]==updated
    assert api.list_tags_for_resource(ResourceARN=arn)['Tags']==[{'Key':'environment','Value':'local'}]
    assert api.delete_sampling_rule(RuleARN=arn)['SamplingRuleRecord']==updated
    assert len(api.get_sampling_rules()['SamplingRuleRecords'])==1
    error('InvalidRequestException',api.delete_sampling_rule,RuleName='Default')


def test_sampling_validation_quota_and_atomicity(xray):
    _,api,_=xray
    saved=api.create_sampling_rule(SamplingRule=rule())['SamplingRuleRecord']
    endpoint=api.meta.endpoint_url+'/UpdateSamplingRule'
    # Use the SDK's signer while sending malformed JSON values the model blocks.
    from botocore.awsrequest import AWSRequest
    from botocore.auth import SigV4Auth
    from botocore.credentials import Credentials
    for change in [{'FixedRate':2},{'Priority':0},{'Priority':2.5},{'ReservoirSize':-1},{'Attributes':{'bad':123}},{'Attributes':{str(v):'x' for v in range(6)}}]:
        req=AWSRequest(method='POST',url=endpoint,data=json.dumps({'SamplingRuleUpdate':{'RuleName':'application','ServiceName':'must-not-persist',**change}}),headers={'Content-Type':'application/json'})
        SigV4Auth(Credentials('test','test'),'xray','us-east-1').add_auth(req)
        response=requests.post(endpoint,data=req.data,headers=dict(req.headers),timeout=5)
        assert response.status_code==400,response.text
        assert api.get_sampling_rules()['SamplingRuleRecords'][0]==saved
    for i in range(24):api.create_sampling_rule(SamplingRule=rule('rule-'+str(i),Priority=20+i))
    error('RuleLimitExceededException',api.create_sampling_rule,SamplingRule=rule('overflow'))
    assert len(api.get_sampling_rules()['SamplingRuleRecords'])==26
    api.delete_sampling_rule(RuleName='rule-0');api.create_sampling_rule(SamplingRule=rule('replacement'))
    api.put_telemetry_records(TelemetryRecords=[{'Timestamp':time.time(),'SegmentsReceivedCount':10,'SegmentsSentCount':10}])
    assert summaries(api,**window())==[]


def test_trace_retention_and_capacity(xray):
    _,api,database=xray
    stale=segment(start_time=time.time()-31*86400,end_time=time.time()-31*86400+1)
    assert put(api,stale)==[] and api.batch_get_traces(TraceIds=[stale['trace_id']])['Traces']==[]
    oldest=segment(start_time=time.time()-100,end_time=time.time()-99);put(api,oldest)
    for i in range(100):assert put(api,*[segment() for _ in range(100)])==[]
    assert api.batch_get_traces(TraceIds=[oldest['trace_id']])['Traces']==[]
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM xray_traces').fetchone()[0]==10000
        assert db.execute('SELECT count(*) FROM xray_segments').fetchone()[0]==10000


def test_shared_trace_bounds_shrink_after_batched_replacement(xray):
    _,api,database=xray
    start=int(time.time())
    first=segment(start_time=start-20,end_time=start+20)
    middle=segment(trace_id=first['trace_id'],start_time=start,end_time=start+1)
    last=segment(trace_id=first['trace_id'],start_time=start-10,end_time=start+30)
    other=segment(start_time=start-5,end_time=start+5)
    assert put(api,first,middle,last,other)==[]
    assert api.batch_get_traces(TraceIds=[first['trace_id']])['Traces'][0]['Duration']==50
    first.update(start_time=start+2,end_time=start+3)
    last.update(start_time=start+4,end_time=start+5)
    retried={**last,'end_time':start+6}
    assert put(api,first,last,retried)==[]
    saved=api.batch_get_traces(TraceIds=[first['trace_id'],other['trace_id']])['Traces']
    assert saved[0]['Duration']==6 and len(saved[0]['Segments'])==3
    assert saved[1]['Duration']==10
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_bounds BEFORE UPDATE ON xray_traces BEGIN SELECT RAISE(FAIL,'injected bounds failure'); END")
    with pytest.raises(ClientError):put(api,{**first,'end_time':start+10},segment())
    assert api.batch_get_traces(TraceIds=[first['trace_id']])['Traces'][0]==saved[0]
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM xray_traces').fetchone()[0]==2
        db.execute('DROP TRIGGER reject_bounds')
