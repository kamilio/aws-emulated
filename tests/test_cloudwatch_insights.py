import datetime as dt
import time

from test_cloudwatch_metrics import client
from test_cloudwatch_alarms import state, info
from test_ec2_acls import failure


def expression(aggregate='MAX'):
    return f'SELECT {aggregate}(MemoryBytes) FROM SCHEMA("Example/Backend", Environment, ServiceName, TaskId) WHERE ServiceName = \'backend\' AND Environment = \'local\''


def timestamp(seconds): return dt.datetime.fromtimestamp(seconds,dt.timezone.utc)


def publish(api,at,task,value,**dimensions):
    dims={'Environment':'local','ServiceName':'backend','TaskId':task,**dimensions}
    api.put_metric_data(Namespace='Example/Backend',MetricData=[{'MetricName':'MemoryBytes','Value':value,'Timestamp':timestamp(at),'Unit':'Bytes','Dimensions':[{'Name':k,'Value':v} for k,v in dims.items()]}])


def test_queries_aggregate_exact_schemas_and_paginate_with_sample_watermarks(emulator):
    _,endpoint,_=emulator();api=client(endpoint)
    end=int(time.time()//60)*60
    for minutes,a,b in [(3,100,50),(1,5,20)]:
        publish(api,end-minutes*60+1,'a',a)
        publish(api,end-minutes*60+2,'b',b)
        publish(api,end-minutes*60+3,'c',999,Model='extra-dimension')
        publish(api,end-minutes*60+4,'d',888,Environment='other')
    expected={'MAX':[100,20],'MIN':[50,5],'SUM':[150,25],'AVG':[75,12.5],'COUNT':[2,2]}
    for aggregate,values in expected.items():
        result=api.get_metric_data(StartTime=timestamp(end-240),EndTime=timestamp(end),ScanBy='TimestampAscending',MetricDataQueries=[{'Id':'fleet','Expression':expression(aggregate),'Period':60,'ReturnData':True}])['MetricDataResults'][0]
        assert result['Values']==values
        assert result['Timestamps']==[timestamp(end-180),timestamp(end-60)]
    request=dict(StartTime=timestamp(end-240),EndTime=timestamp(end),ScanBy='TimestampAscending',MaxDatapoints=1,MetricDataQueries=[{'Id':'fleet','Expression':expression(),'Period':60}])
    page=api.get_metric_data(**request)
    publish(api,end-59,'e',1000)
    next_page=api.get_metric_data(**request,NextToken=page['NextToken'])
    assert next_page['MetricDataResults'][0]['Values']==[20]
    for query,code in [(expression()+' GROUP BY TaskId','NotImplemented'),(expression()+'; DROP TABLE cloudwatch_samples','InvalidParameterValue'),(expression().replace('MAX','UNSUPPORTED'),'NotImplemented')]:
        failure(code,api.get_metric_data,StartTime=timestamp(end-240),EndTime=timestamp(end),MetricDataQueries=[{'Id':'fleet','Expression':query,'Period':60}])


def test_wall_clock_alarm_preserves_missing_minutes_and_recovers_after_restart(emulator):
    process,endpoint,_=emulator();api=client(endpoint)
    end=int(time.time()//60)*60
    publish(api,end-179,'a',100)
    publish(api,end-59,'b',20)
    base=dict(EvaluationPeriods=2,DatapointsToAlarm=2,Threshold=10,ComparisonOperator='GreaterThanThreshold',TreatMissingData='notBreaching',Metrics=[{'Id':'fleet','Expression':expression(),'Period':60,'ReturnData':True}])
    api.put_metric_alarm(AlarmName='wall',EvaluationWindow={'WallClockWindow':{'Timezone':'UTC'}},**base)
    api.put_metric_alarm(AlarmName='sliding',**base)
    state(api,'OK','wall');state(api,'ALARM','sliding')
    alarm=info(api,'wall')
    assert alarm['Metrics']==base['Metrics'] and 'MetricName' not in alarm and 'Period' not in alarm
    failure('NotImplemented',api.put_metric_alarm,AlarmName='wall',EvaluationWindow={'WallClockWindow':{'Timezone':'invalid'}},**base)
    assert info(api,'wall')['EvaluationWindow']=={'WallClockWindow':{'Timezone':'UTC'}}
    publish(api,end-119,'a',15)
    state(api,'ALARM','wall')
    process.kill();process.wait(timeout=15);emulator()
    assert info(api,'wall')['StateValue']=='ALARM'
    # A normal MetricStat query uses the same alarm machinery.
    api.put_metric_alarm(AlarmName='one-metric',EvaluationPeriods=1,Threshold=10,ComparisonOperator='GreaterThanThreshold',Metrics=[{'Id':'single','MetricStat':{'Metric':{'Namespace':'Example/Backend','MetricName':'MemoryBytes','Dimensions':[{'Name':'Environment','Value':'local'},{'Name':'ServiceName','Value':'backend'},{'Name':'TaskId','Value':'b'}]},'Period':60,'Stat':'Maximum'},'ReturnData':True}])
    state(api,'ALARM','one-metric')


def test_unquoted_namespaces_and_schema_function_disambiguation(emulator):
    import pytest
    from botocore.exceptions import ClientError
    _,endpoint,_=emulator();api=client(endpoint)
    end=int(time.time()//60)*60
    for namespace in ['AlarmTests','Alarm_Tests2','SCHEMA','schema','Example/Backend','Example.Backend','Example-Backend']:
        api.put_metric_data(Namespace=namespace,MetricData=[
            {'MetricName':'Requests','Value':4,'Timestamp':timestamp(end-59)},
            {'MetricName':'Requests','Value':8,'Timestamp':timestamp(end-59),'Dimensions':[{'Name':'Worker','Value':'a'}]}])
    def values(source):
        return api.get_metric_data(StartTime=timestamp(end-60),EndTime=timestamp(end),MetricDataQueries=[{'Id':'q','Expression':f'SELECT AVG(Requests) FROM {source}','Period':60}])['MetricDataResults'][0]['Values']
    for namespace in ['AlarmTests','Alarm_Tests2','SCHEMA','schema']:
        assert values(namespace)==[6]
        assert values(f'"{namespace}"')==[6]
        assert values(f'SCHEMA({namespace})')==[4]
        assert values(f'schema ({namespace}, Worker)')==[8]
        assert values(f'SCHEMA("{namespace}", Worker)')==[8]
    for namespace in ['Example/Backend','Example.Backend','Example-Backend']:
        assert values(f'"{namespace}"')==[6]
        assert values(f'SCHEMA("{namespace}", Worker)')==[8]
        with pytest.raises(ClientError):values(namespace)
        with pytest.raises(ClientError):values(f'SCHEMA({namespace}, Worker)')
    for source in ['SCHEMAfoo(AlarmTests)','"SCHEMA"(AlarmTests)','SCHEMA()','SCHEMA(AlarmTests,)']:
        with pytest.raises(ClientError):values(source)
