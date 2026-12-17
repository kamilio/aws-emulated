"""Predictive capacity uses published hourly history and durable ECS scaling."""
import datetime as dt
import json
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError
from test_applicationautoscaling import SCOPE, start, count
from test_applicationautoscaling_schedule import wait
from test_iam_service_linked import client


def configuration(**changes):
    return dict(MetricSpecifications=[{'TargetValue':25,'PredefinedMetricPairSpecification':{'PredefinedMetricType':'ECSServiceCPUUtilization'}}],**changes)


def policy(api,config=None):
    return api.put_scaling_policy(**SCOPE,PolicyName='predict',PolicyType='PredictiveScaling',PredictiveScalingPolicyConfiguration=config or configuration())


def history(cw,hours=48):
    hour=int(time.time()//3600)*3600
    dims=[{'Name':'ClusterName','Value':'app'},{'Name':'ServiceName','Value':'web'}]
    for namespace,metric,value in [('AWS/ECS','CPUUtilization',50),('ECS/ContainerInsights','RunningTaskCount',2)]:
        cw.put_metric_data(Namespace=namespace,MetricData=[{'MetricName':metric,'Timestamp':dt.datetime.fromtimestamp(hour-i*3600+1,dt.timezone.utc),'Value':value,'Dimensions':dims} for i in range(1,hours+1)])
    return hour


def forecast(api,hour,**changes):
    request=dict(SCOPE,PolicyName='predict',StartTime=dt.datetime.fromtimestamp(hour,dt.timezone.utc),EndTime=dt.datetime.fromtimestamp(hour+48*3600,dt.timezone.utc))
    return api.get_predictive_scaling_forecast(**{**request,**changes})


def test_predictive_history_hour_boundaries_restart_refresh_and_delete(emulator):
    process,endpoint,database,ecs,api=start(emulator);cw=client(endpoint,'cloudwatch')
    api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=10)
    hour=history(cw);arn=policy(api)['PolicyARN']
    result=forecast(api,hour)
    assert len(result['CapacityForecast']['Values'])==48
    assert result['CapacityForecast']['Values']==[4]*48
    assert result['LoadForecast'][0]['Values']==[100]*48
    assert count(ecs)==0
    selected=forecast(api,hour,StartTime=dt.datetime.fromtimestamp(hour+1,dt.timezone.utc),EndTime=dt.datetime.fromtimestamp(hour+7200,dt.timezone.utc))
    assert selected['CapacityForecast']['Timestamps']==[dt.datetime.fromtimestamp(hour+3600,dt.timezone.utc)]
    process.kill();process.wait(timeout=10);emulator()
    assert forecast(api,hour)['UpdateTime']==result['UpdateTime']
    with sqlite3.connect(database) as db:
        saved=json.loads(db.execute('SELECT document FROM application_scaling_forecasts WHERE policy=?',(arn,)).fetchone()[0])
        for series in [saved['CapacityForecast'],saved['LoadForecast'][0]]:
            series['Timestamps'].insert(0,hour-3600);series['Values'].insert(0,123)
        db.execute('UPDATE application_scaling_forecasts SET updated=0,document=? WHERE policy=?',(json.dumps(saved),arn))
    refreshed=forecast(api,hour-3600,EndTime=dt.datetime.fromtimestamp(hour+3600,dt.timezone.utc))
    assert refreshed['CapacityForecast']['Values']==[123,4]
    assert refreshed['UpdateTime']>=result['UpdateTime']
    api.delete_scaling_policy(**SCOPE,PolicyName='predict')
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM application_scaling_forecasts').fetchone()[0]==0
    with pytest.raises(ClientError,match='ValidationException'):forecast(api,hour)


def test_predictive_scale_out_maximum_buffer_no_scale_in_and_restart(emulator):
    process,endpoint,database,ecs,api=start(emulator);cw=client(endpoint,'cloudwatch')
    api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=3)
    history(cw);policy(api,configuration(Mode='ForecastAndScale',SchedulingBufferTime=0))
    wait(lambda:count(ecs)==3)
    before=len(api.describe_scaling_activities(**SCOPE)['ScalingActivities'])
    process.kill();process.wait(timeout=10);emulator();time.sleep(.2)
    assert count(ecs)==3 and len(api.describe_scaling_activities(**SCOPE)['ScalingActivities'])==before
    policy(api,configuration(Mode='ForecastAndScale',MaxCapacityBreachBehavior='IncreaseMaxCapacity',MaxCapacityBuffer=50))
    wait(lambda:count(ecs)==4)
    target=api.describe_scalable_targets(ServiceNamespace='ecs')['ScalableTargets'][0]
    assert target['MaxCapacity']==6
    config=configuration(Mode='ForecastAndScale');config['MetricSpecifications'][0]['TargetValue']=100
    policy(api,config);time.sleep(.3)
    assert count(ecs)==4


def test_predictive_custom_math_validation_insufficient_history_and_scope(emulator):
    _,endpoint,database,ecs,api=start(emulator);cw=client(endpoint,'cloudwatch')
    api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=10)
    hour=history(cw,hours=23);policy(api)
    with pytest.raises(ClientError,match='24 hours'):forecast(api,hour)
    history(cw,hours=24)
    def metric(namespace,name):return {'MetricDataQueries':[{'Id':'metric','MetricStat':{'Metric':{'Namespace':namespace,'MetricName':name,'Dimensions':[{'Name':'ClusterName','Value':'app'},{'Name':'ServiceName','Value':'web'}]},'Stat':'Average'}}]}
    spec={'TargetValue':25,'CustomizedScalingMetricSpecification':metric('AWS/ECS','CPUUtilization'),'CustomizedCapacityMetricSpecification':metric('ECS/ContainerInsights','RunningTaskCount'),'CustomizedLoadMetricSpecification':metric('AWS/ECS','CPUUtilization')}
    spec['CustomizedLoadMetricSpecification']['MetricDataQueries'][0]['ReturnData']=False
    spec['CustomizedLoadMetricSpecification']['MetricDataQueries'].append({'Id':'load','Expression':'metric * 2','ReturnData':True})
    policy(api,{'MetricSpecifications':[spec]})
    assert forecast(api,hour)['CapacityForecast']['Values']==[4]*48
    for changes in [{'Mode':'bad'},{'SchedulingBufferTime':3600},{'MaxCapacityBuffer':10},{'MaxCapacityBreachBehavior':'IncreaseMaxCapacity'}]:
        with pytest.raises(ClientError,match='ValidationException'):policy(api,configuration(**changes))
    config=configuration();config['MetricSpecifications'][0]['TargetValue']=0
    with pytest.raises(ClientError,match='ValidationException'):policy(api,config)
    for changes in [{'EndTime':dt.datetime.fromtimestamp(hour,dt.timezone.utc)},{'EndTime':dt.datetime.fromtimestamp(hour+31*86400,dt.timezone.utc)},{'StartTime':dt.datetime.fromtimestamp(hour-367*86400,dt.timezone.utc)}]:
        with pytest.raises(ClientError,match='ValidationException'):forecast(api,hour,**changes)
    with pytest.raises(ClientError,match='ValidationException'):forecast(client(endpoint,'application-autoscaling',region='eu-west-1'),hour)
    with sqlite3.connect(database) as db:db.execute('UPDATE application_scaling_policies SET remote_cloudwatch=1')
    with pytest.raises(ClientError,match='NotImplemented'):forecast(api,hour)


def test_predictive_zero_load_and_missing_aligned_capacity(emulator):
    _,endpoint,_,ecs,api=start(emulator);cw=client(endpoint,'cloudwatch')
    api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=10)
    hour=int(time.time()//3600)*3600
    dims=[{'Name':'ClusterName','Value':'app'},{'Name':'ServiceName','Value':'web'}]
    def publish(namespace,metric,items):
        cw.put_metric_data(Namespace=namespace,MetricData=[{'MetricName':metric,'Timestamp':dt.datetime.fromtimestamp(hour-i*3600+1,dt.timezone.utc),'Value':value,'Dimensions':dims} for i,value in items])
    publish('AWS/ECS','CPUUtilization',[(i,0 if i%2 else 50) for i in range(1,25)])
    publish('ECS/ContainerInsights','RunningTaskCount',[(i,2) for i in range(2,25)])
    policy(api)
    with pytest.raises(ClientError,match='aligned'):forecast(api,hour)
    publish('ECS/ContainerInsights','RunningTaskCount',[(1,0)])
    result=forecast(api,hour)
    assert result['CapacityForecast']['Values'].count(0)==24
    assert result['CapacityForecast']['Values'].count(4)==24
    tiny=configuration();tiny['MetricSpecifications'][0]['TargetValue']=1e-300
    policy(api,tiny)
    with pytest.raises(ClientError,match='capacity|numeric'):forecast(api,hour)


def test_predictive_forecast_scales_real_installed_processes_without_docker(emulator,tmp_path):
    import sys
    from test_ecs import definition
    markers=tmp_path/'starts';markers.mkdir()
    worker=tmp_path/'worker.py'
    worker.write_text('import os,time\nfrom pathlib import Path\nPath("starts",str(os.getpid())).write_text("started")\ntime.sleep(60)\n')
    manifest=tmp_path/'images.json'
    manifest.write_text(json.dumps({'app:local':{'entryPoint':[sys.executable,str(worker)],'workingDirectory':str(tmp_path)}}))
    process,endpoint,_=emulator('--ecs-local',str(manifest),'--docker','/nonexistent/docker')
    ecs=client(endpoint,'ecs');api=client(endpoint,'application-autoscaling');cw=client(endpoint,'cloudwatch')
    ecs.create_cluster(clusterName='app')
    definition(ecs,networkMode='none',containerDefinitions=[{'name':'worker','image':'app:local','memory':64,'stopTimeout':1}])
    ecs.create_service(cluster='app',serviceName='web',taskDefinition='app',desiredCount=0)
    api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=3)
    hour=history(cw);policy(api)
    assert forecast(api,hour)['CapacityForecast']['Values']==[4]*48
    assert count(ecs)==0 and list(markers.iterdir())==[]
    process.kill();process.wait(timeout=10);emulator()
    policy(api,configuration(Mode='ForecastAndScale'))
    wait(lambda:len(list(markers.iterdir()))==3)
    assert count(ecs)==3
    pids={int(path.name) for path in markers.iterdir()}
    assert len(pids)==3 and all(path.read_text()=='started' for path in markers.iterdir())
    tasks=ecs.list_tasks(cluster='app',serviceName='web')['taskArns']
    assert len(tasks)==3
    api.delete_scaling_policy(**SCOPE,PolicyName='predict')
    api.deregister_scalable_target(**SCOPE)
    ecs.update_service(cluster='app',service='web',desiredCount=0)
    wait(lambda:not ecs.list_tasks(cluster='app',serviceName='web')['taskArns'])


def test_expired_historical_forecast_survives_missing_recent_metrics_without_stale_future(emulator):
    process,endpoint,database,_,api=start(emulator);cw=client(endpoint,'cloudwatch')
    api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=10)
    hour=history(cw);arn=policy(api)['PolicyARN'];original=forecast(api,hour)
    with sqlite3.connect(database) as db:
        saved=json.loads(db.execute('SELECT document FROM application_scaling_forecasts WHERE policy=?',(arn,)).fetchone()[0])
        for series in [saved['CapacityForecast'],saved['LoadForecast'][0]]:
            series['Timestamps'].insert(0,hour-3600);series['Values'].insert(0,123)
        db.execute('UPDATE application_scaling_forecasts SET updated=0,document=? WHERE policy=?',(json.dumps(saved),arn))
        db.execute('DELETE FROM cloudwatch_samples')
    process.kill();process.wait(timeout=10);emulator()
    past=forecast(api,hour-3600,EndTime=dt.datetime.fromtimestamp(hour,dt.timezone.utc))
    assert past['CapacityForecast']['Values']==[123]
    assert past['LoadForecast'][0]['Values']==[123]
    assert past['UpdateTime']==original['UpdateTime']
    for beginning in [hour-3600,hour]:
        with pytest.raises(ClientError,match='24 hours'):forecast(api,beginning)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT updated FROM application_scaling_forecasts WHERE policy=?',(arn,)).fetchone()[0]==0
