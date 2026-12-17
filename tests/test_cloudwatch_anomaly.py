"""Local causal anomaly bands: real metrics and alarms, without claiming AWS ML fidelity."""
import datetime as dt
import json
import time

import pytest
from botocore.exceptions import ClientError
from test_cloudwatch_metrics import client
from test_cloudwatch_alarms import state


def timestamp(seconds):
    return dt.datetime.fromtimestamp(seconds,dt.timezone.utc)


def queries(name='Load',expression=None):
    result=[{'Id':'m','MetricStat':{'Metric':{'Namespace':'AnomalyTests','MetricName':name},'Period':60,'Stat':'Average'},'ReturnData':False}]
    if expression:result.append({'Id':'e','Expression':expression,'ReturnData':True})
    return result


def put(api,name,points):
    api.put_metric_data(Namespace='AnomalyTests',MetricData=[{'MetricName':name,'Timestamp':timestamp(at+1),'Value':value} for at,value in points])


def bounds(api,start,end,name='Load',width=2,**extra):
    q=queries(name);q.append({'Id':'band','Expression':f'ANOMALY_DETECTION_BAND(m, {width})','ReturnData':True})
    return api.get_metric_data(StartTime=timestamp(start),EndTime=timestamp(end),MetricDataQueries=q,ScanBy='TimestampAscending',**extra)


@pytest.mark.parametrize('protocol',['query','smithy-rpc-v2-cbor'])
def test_anomaly_detector_control_filters_validation_and_restart(emulator,monkeypatch,protocol):
    import botocore.model
    monkeypatch.setattr(botocore.model,'PRIORITY_ORDERED_SUPPORTED_PROTOCOLS',[protocol,*botocore.model.PRIORITY_ORDERED_SUPPORTED_PROTOCOLS])
    process,endpoint,_=emulator();api=client(endpoint);now=int(time.time()//60)*60
    single={'Namespace':'AnomalyTests','MetricName':'Load','Stat':'Average','Dimensions':[{'Name':'B','Value':'2'},{'Name':'A','Value':'1'}]}
    config={'ExcludedTimeRanges':[{'StartTime':timestamp(now-600),'EndTime':timestamp(now-300)}],'MetricTimezone':'America/New_York','AdaptationSpeed':'FAST','OutlierFilteringStrength':'STRICT'}
    identifier=api.put_anomaly_detector(**single,Configuration=config,MetricCharacteristics={'PeriodicSpikes':False})['AnomalyDetectorId']
    found=api.describe_anomaly_detectors()['AnomalyDetectors'];assert len(found)==1
    assert found[0]['StateValue']=='PENDING_TRAINING' and found[0]['Configuration']==config
    single['Dimensions'].reverse()
    assert api.put_anomaly_detector(SingleMetricAnomalyDetector=single,Configuration=config)['AnomalyDetectorId']==identifier
    assert api.describe_anomaly_detectors(AnomalyDetectorIds=[identifier])['AnomalyDetectors'][0]['AnomalyDetectorId']==identifier
    assert len(api.describe_anomaly_detectors()['AnomalyDetectors'])==1
    metricmath={'MetricDataQueries':queries(expression='m * 2')}
    math_id=api.put_anomaly_detector(MetricMathAnomalyDetector=metricmath)['AnomalyDetectorId']
    default_return=json.loads(json.dumps(metricmath));default_return['MetricDataQueries'][-1].pop('ReturnData')
    assert api.put_anomaly_detector(MetricMathAnomalyDetector=default_return)['AnomalyDetectorId']==math_id
    assert len(api.describe_anomaly_detectors()['AnomalyDetectors'])==1
    all_detectors=api.describe_anomaly_detectors(AnomalyDetectorTypes=['SINGLE_METRIC','METRIC_MATH'],MaxResults=1)
    assert len(all_detectors['AnomalyDetectors'])==1 and all_detectors.get('NextToken')
    assert len(api.describe_anomaly_detectors(AnomalyDetectorTypes=['SINGLE_METRIC','METRIC_MATH'],MaxResults=1,NextToken=all_detectors['NextToken'])['AnomalyDetectors'])==1
    assert client(endpoint,region='us-west-2').describe_anomaly_detectors()['AnomalyDetectors']==[]
    assert client(endpoint,account='123456789012').describe_anomaly_detectors()['AnomalyDetectors']==[]
    for invalid in [dict(single,SingleMetricAnomalyDetector=single),dict(single,Configuration={'ExcludedTimeRanges':[{'StartTime':timestamp(now),'EndTime':timestamp(now-1)}]}),dict(single,Configuration={'MetricTimezone':'Invalid/Zone'}),dict(single,MetricCharacteristics={'PeriodicSpikes':True})]:
        with pytest.raises(ClientError):api.put_anomaly_detector(**invalid)
    process.terminate();process.wait(timeout=30);emulator()
    assert api.describe_anomaly_detectors()['AnomalyDetectors'][0]['Configuration']==config
    api.delete_anomaly_detector(AnomalyDetectorId=identifier)
    api.delete_anomaly_detector(MetricMathAnomalyDetector=metricmath)
    assert api.describe_anomaly_detectors(AnomalyDetectorTypes=['SINGLE_METRIC','METRIC_MATH'])['AnomalyDetectors']==[]
    with pytest.raises(api.exceptions.ResourceNotFoundException):api.delete_anomaly_detector(SingleMetricAnomalyDetector=single)


def test_causal_band_history_width_exclusions_metric_math_and_restart(emulator):
    process,endpoint,_=emulator();api=client(endpoint);end=int(time.time()//60)*60
    baseline=[(end-i*60,10) for i in range(40,1,-1)]
    put(api,'Load',baseline+[(end-60,100)])
    api.put_anomaly_detector(Namespace='AnomalyTests',MetricName='Load',Stat='Average')
    assert api.describe_anomaly_detectors()['AnomalyDetectors'][0]['StateValue']=='TRAINED'
    short=bounds(api,end-60,end)['MetricDataResults'];wide=bounds(api,end-600,end)['MetricDataResults']
    assert len(short)==2 and all(r['Timestamps']==[timestamp(end-60)] for r in short)
    low,high=[r['Values'][0] for r in short]
    assert 0<low<10<high<20
    assert [r['Values'][-1] for r in wide]==[low,high]
    wider=bounds(api,end-60,end,width=4)['MetricDataResults']
    assert wider[0]['Values'][0]<low and wider[1]['Values'][0]>high
    # Configuration excludes a spike from future training without hiding its measurement.
    put(api,'Load',[(end,10)])
    api.put_anomaly_detector(Namespace='AnomalyTests',MetricName='Load',Stat='Average',Configuration={'ExcludedTimeRanges':[{'StartTime':timestamp(end-60),'EndTime':timestamp(end)}]})
    excluded=bounds(api,end,end+60)['MetricDataResults']
    assert [r['Values'][0] for r in excluded]==[low,high]
    q=queries(expression='m * 2');q[-1]['ReturnData']=False
    q.extend([{'Id':'ad','Expression':'ANOMALY_DETECTION_BAND(e)','ReturnData':False},{'Id':'lower','Expression':'FIRST(ad)','ReturnData':True},{'Id':'upper','Expression':'LAST(ad)','ReturnData':True}])
    api.put_anomaly_detector(MetricMathAnomalyDetector={'MetricDataQueries':queries(expression='m * 2')})
    result=api.get_metric_data(StartTime=timestamp(end-60),EndTime=timestamp(end),MetricDataQueries=q)['MetricDataResults']
    assert [r['Values'][0] for r in result]==pytest.approx([low*2,high*2])
    page=bounds(api,end-600,end,MaxDatapoints=3);assert page.get('NextToken')
    process.terminate();process.wait(timeout=30);emulator()
    assert bounds(api,end,end+60)['MetricDataResults']==excluded
    assert bounds(api,end-600,end,MaxDatapoints=3,NextToken=page['NextToken'])['MetricDataResults']
    for expr in ['ANOMALY_DETECTION_BAND(1)','ANOMALY_DETECTION_BAND(m, 0)','ANOMALY_DETECTION_BAND(m, -1)']:
        q=queries();q.append({'Id':'ad','Expression':expr})
        with pytest.raises(ClientError):api.get_metric_data(StartTime=timestamp(end-60),EndTime=timestamp(end),MetricDataQueries=q)


def test_anomaly_alarms_causal_spike_low_upper_missing_and_restart(emulator):
    process,endpoint,_=emulator();api=client(endpoint);end=int(time.time()//60)*60
    history=[(end-i*60,10) for i in range(40,9,-1)]
    put(api,'Load',history+[(end-60,100)]);put(api,'Missing',history)
    def alarm(name,metric='Load',comparison='GreaterThanUpperThreshold',missing='missing'):
        q=queries(metric);q[0]['ReturnData']=True;q.append({'Id':'ad','Expression':'ANOMALY_DETECTION_BAND(m)','ReturnData':True})
        api.put_metric_alarm(AlarmName=name,Metrics=q,ThresholdMetricId='ad',EvaluationPeriods=1,ComparisonOperator=comparison,TreatMissingData=missing)
    alarm('upper');alarm('lower',comparison='LessThanLowerThreshold');alarm('outside',comparison='LessThanLowerOrGreaterThanUpperThreshold')
    high=state(api,'ALARM','upper');state(api,'OK','lower');state(api,'ALARM','outside')
    evaluated=json.loads(high['StateReasonData'])['evaluatedDatapoints'][0]
    assert evaluated['value']==100 and evaluated['upperBound']<20
    alarm('missing',metric='Missing');state(api,'INSUFFICIENT_DATA','missing')
    alarm('breaching',metric='Missing',missing='breaching');state(api,'ALARM','breaching')
    # Same bucket now averages -100; prior history and its band remain unchanged.
    put(api,'Load',[(end-60,-300)])
    state(api,'OK','upper');state(api,'ALARM','lower');state(api,'ALARM','outside')
    process.terminate();process.wait(timeout=30);emulator()
    state(api,'ALARM','lower');state(api,'INSUFFICIENT_DATA','missing')
    q=queries();q[0]['ReturnData']=True;q.append({'Id':'ad','Expression':'m*2','ReturnData':False})
    with pytest.raises(ClientError):api.put_metric_alarm(AlarmName='bad',Metrics=q,ThresholdMetricId='ad',EvaluationPeriods=1,ComparisonOperator='GreaterThanUpperThreshold')

    q[-1]['Expression']='ANOMALY_DETECTION_BAND(m)'
    with pytest.raises(ClientError,match='Auto Scaling'):
        api.put_metric_alarm(AlarmName='bad-scaling',Metrics=q,ThresholdMetricId='ad',EvaluationPeriods=1,ComparisonOperator='GreaterThanUpperThreshold',AlarmActions=['arn:aws:autoscaling:us-east-1:000000000000:scalingPolicy:00000000-0000-0000-0000-000000000000:autoScalingGroupName/workers:policyName/scale'])
