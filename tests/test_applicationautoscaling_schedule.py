import datetime as dt
import os
import sqlite3
import time

import pytest

from test_applicationautoscaling import SCOPE, start, count
from test_iam_service_linked import client, error


def due(database, name='scheduled'):
    with sqlite3.connect(database) as db:
        return db.execute('SELECT due FROM application_scaling_schedules WHERE name=?', (name,)).fetchone()[0]


def wait(predicate):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if result := predicate(): return result
        time.sleep(.05)
    raise AssertionError('Schedule did not reach expected state')


def put(api, name='scheduled', **kwargs):
    request = dict(SCOPE, ScheduledActionName=name, Schedule='rate(1 minute)', ScalableTargetAction={'MinCapacity': 1, 'MaxCapacity': 3})
    request.update(kwargs)
    api.put_scheduled_action(**request)


def target(api):
    return api.describe_scalable_targets(ServiceNamespace='ecs')['ScalableTargets'][0]


def actions(api, **kwargs):
    return api.describe_scheduled_actions(ServiceNamespace='ecs', **kwargs)['ScheduledActions']


def force(database, name='scheduled', stamp=None):
    stamp = time.time() - 1 if stamp is None else stamp
    with sqlite3.connect(database) as db:
        db.execute('UPDATE application_scaling_schedules SET due=? WHERE name=?', (stamp, name))
    return stamp


def test_schedule_configuration_partial_updates_names_pagination_and_scope(emulator):
    process, endpoint, database, ecs, api = start(emulator)
    error('ObjectNotFoundException', lambda **kw: put(api, **kw))
    api.register_scalable_target(**SCOPE, MinCapacity=0, MaxCapacity=5)
    put(api, StartTime=dt.datetime.now(dt.timezone.utc)+dt.timedelta(hours=1), EndTime=dt.datetime.now(dt.timezone.utc)+dt.timedelta(hours=3))
    original = actions(api)[0]
    assert original['ScheduledActionARN'].startswith('arn:aws:autoscaling:us-east-1:000000000000:scheduledAction:')
    assert due(database) == original['StartTime'].timestamp()
    api.put_scheduled_action(**SCOPE, ScheduledActionName='scheduled', ScalableTargetAction={'MinCapacity': 2})
    updated = actions(api)[0]
    assert 'StartTime' not in updated and 'EndTime' not in updated
    assert updated['Schedule']=='rate(1 minute)' and updated['ScalableTargetAction']=={'MinCapacity':2}
    assert updated['CreationTime']==original['CreationTime'] and updated['ScheduledActionARN']==original['ScheduledActionARN']
    checkpoint=due(database)
    api.put_scheduled_action(**SCOPE,ScheduledActionName='scheduled',ScalableTargetAction={'MinCapacity':1})
    assert due(database)==checkpoint
    put(api,'second')
    page=api.describe_scheduled_actions(ServiceNamespace='ecs',MaxResults=1)
    assert len(page['ScheduledActions'])==1 and page['NextToken']
    assert api.describe_scheduled_actions(ServiceNamespace='ecs',NextToken=page['NextToken'])['ScheduledActions'][0]['ScheduledActionName']=='second'
    error('InvalidNextTokenException',api.describe_scheduled_actions,**SCOPE,NextToken=page['NextToken'])
    assert len(actions(api,ScheduledActionNames=['second']))==1
    assert actions(api,ResourceId='service/app/missing')==[]
    assert actions(client(endpoint,'application-autoscaling',account='123456789012'))==[]
    assert actions(client(endpoint,'application-autoscaling',region='eu-west-1'))==[]
    process.kill();process.wait(timeout=10);emulator(executable=os.environ.get('AWS_MOCK_APPLICATION_SCALING_BINARY'))
    assert due(database)==checkpoint
    api.delete_scheduled_action(**SCOPE,ScheduledActionName='second')
    error('ObjectNotFoundException',api.delete_scheduled_action,**SCOPE,ScheduledActionName='second')
    api.deregister_scalable_target(**SCOPE)
    assert actions(api)==[] and count(ecs)==0
    with sqlite3.connect(database) as db: assert db.execute('SELECT count(*) FROM application_scaling_schedules').fetchone()[0]==0


def test_schedule_validation_and_atomic_put(emulator):
    _,endpoint,database,ecs,api=start(emulator)
    api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=5)
    put(api)
    original=actions(api);checkpoint=due(database)
    future=dt.datetime.now(dt.timezone.utc)+dt.timedelta(hours=1)
    for invalid in [
        {'Schedule':'at(2020-01-01T00:00:00)'}, {'Schedule':'at(2099-02-31T00:00:00)'},
        {'Schedule':'at(2099-01-01T00:00:00Z)'}, {'Schedule':'cron(* * * * * *)'},
        {'Schedule':'rate(0 minutes)'}, {'Schedule':'rate(1 second)'}, {'Schedule':'rate(1 minutes)'},
        {'Timezone':'Invalid/City'}, {'ScheduledActionName':'bad:name'},
        {'ScheduledActionName':' bad'}, {'ScheduledActionName':'bad/'},
        {'ScalableTargetAction':{}},
        {'ScalableTargetAction':{'MinCapacity':6,'MaxCapacity':2}},
        {'StartTime':future,'EndTime':future-dt.timedelta(seconds=1)},
        {'Schedule':'at(2099-01-01T00:00:00)','StartTime':future},
        {'Schedule':'at(2099-03-08T02:30:00)','Timezone':'America/New_York'},
    ]:
        error('ValidationException',lambda **kw: put(api,**kw),**invalid)
        assert actions(api)==original and due(database)==checkpoint
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_schedule BEFORE UPDATE ON application_scaling_schedules BEGIN SELECT RAISE(FAIL,'injected scheduled action failure'); END")
    error('InternalError',lambda **kw: put(api,**kw),Schedule='rate(2 minutes)')
    assert actions(api)==original and due(database)==checkpoint


def test_real_one_time_action_runs_once_and_survives_restart(emulator):
    process,endpoint,database,ecs,api=start(emulator)
    api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=5)
    stamp=dt.datetime.now(dt.timezone.utc)+dt.timedelta(seconds=3)
    put(api,Schedule=stamp.strftime('at(%Y-%m-%dT%H:%M:%S)'),Timezone='Etc/UTC')
    assert abs(due(database)-stamp.timestamp())<1
    wait(lambda: count(ecs)==1)
    assert due(database) is None and target(api)['MinCapacity']==1 and target(api)['MaxCapacity']==3
    events=api.describe_scaling_activities(**SCOPE)['ScalingActivities']
    assert len(events)==1 and events[0]['Cause']=='Scheduled action scheduled'
    assert len(actions(api))==1
    process.kill();process.wait(timeout=10);emulator(executable=os.environ.get('AWS_MOCK_APPLICATION_SCALING_BINARY'))
    assert due(database) is None and api.describe_scaling_activities(**SCOPE)['ScalingActivities']==events


def test_restart_coalesces_rate_preserves_alignment_and_capacity_bounds(emulator):
    process,endpoint,database,ecs,api=start(emulator)
    api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=5)
    put(api)
    process.kill();process.wait(timeout=10)
    stamp=force(database,stamp=time.time()-195)
    emulator(executable=os.environ.get('AWS_MOCK_APPLICATION_SCALING_BINARY'))
    wait(lambda: count(ecs)==1)
    assert abs(due(database)-(stamp+240))<.001
    assert len(api.describe_scaling_activities(**SCOPE)['ScalingActivities'])==1
    put(api,ScalableTargetAction={'MinCapacity':0,'MaxCapacity':0})
    force(database);wait(lambda: count(ecs)==0)
    assert len(api.describe_scaling_activities(**SCOPE)['ScalingActivities'])==2


def test_suspended_and_expired_schedules_do_not_change_capacity(emulator):
    _,endpoint,database,ecs,api=start(emulator)
    api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=5,SuspendedState={'ScheduledScalingSuspended':True})
    put(api)
    force(database);wait(lambda: due(database)>time.time())
    assert count(ecs)==0 and target(api)['MinCapacity']==0
    api.register_scalable_target(**SCOPE,SuspendedState={'ScheduledScalingSuspended':False})
    force(database);wait(lambda: count(ecs)==1)
    put(api,ScalableTargetAction={'MinCapacity':0,'MaxCapacity':0},EndTime=dt.datetime.now(dt.timezone.utc)-dt.timedelta(seconds=1))
    assert due(database) is None
    force(database);wait(lambda: due(database) is None)
    assert count(ecs)==1


def test_checkpoint_failure_rolls_back_ecs_capacity_target_and_activity(emulator):
    process,endpoint,database,ecs,api=start(emulator)
    api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=5)
    put(api)
    with sqlite3.connect(database) as db:
        db.execute('UPDATE application_scaling_schedules SET due=?',(time.time()-1,))
        db.execute("CREATE TRIGGER fail_checkpoint BEFORE UPDATE ON application_scaling_schedules BEGIN SELECT RAISE(ABORT,'injected checkpoint failure'); END")
    wait(lambda:'injected checkpoint failure' in (database.parent/'server.log').read_text())
    assert count(ecs)==0 and target(api)['MinCapacity']==0
    assert api.describe_scaling_activities(**SCOPE)['ScalingActivities']==[]
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_checkpoint')
    emulator(executable=os.environ.get('AWS_MOCK_APPLICATION_SCALING_BINARY'))
    wait(lambda:count(ecs)==1)
    assert len(api.describe_scaling_activities(**SCOPE)['ScalingActivities'])==1


def test_changed_bounds_and_deleted_service_record_failure_without_stalling_other_schedules(emulator):
    _,endpoint,database,ecs,api=start(emulator)
    api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=5)
    put(api,ScalableTargetAction={'MinCapacity':3})
    api.register_scalable_target(**SCOPE,MaxCapacity=2)
    force(database);wait(lambda: due(database)>time.time())
    assert count(ecs)==0 and target(api)['MinCapacity']==0
    assert api.describe_scaling_activities(**SCOPE)['ScalingActivities'][0]['StatusCode']=='Failed'
    put(api,ScalableTargetAction={'MinCapacity':1})
    ecs.delete_service(cluster='app',service='web',force=True)
    force(database);wait(lambda:due(database)>time.time())
    assert all(v['StatusCode']=='Failed' for v in api.describe_scaling_activities(**SCOPE)['ScalingActivities'])


def test_removing_scaling_module_retains_pending_schedules(emulator):
    binary=os.environ.get('AWS_MOCK_S3_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_S3_BINARY')
    process,endpoint,database,ecs,api=start(emulator)
    api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=5)
    put(api)
    original=actions(api)
    process.kill();process.wait(timeout=10)
    stamp=force(database)
    process,_,_=emulator('--endpoint',endpoint,executable=binary)
    time.sleep(.3)
    assert due(database)==stamp
    process.kill();process.wait(timeout=10)
    emulator('--docker','/usr/bin/false',executable=os.environ.get('AWS_MOCK_APPLICATION_SCALING_BINARY'))
    wait(lambda:count(ecs)==1)
    assert actions(api)==original and due(database)>time.time()


def test_restart_orders_recurring_actions_by_their_latest_missed_occurrence(emulator):
    process,endpoint,database,ecs,api=start(emulator)
    api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=5)
    put(api,'open',Schedule='rate(1 hour)',ScalableTargetAction={'MinCapacity':1,'MaxCapacity':1})
    put(api,'close',Schedule='rate(1 hour)',ScalableTargetAction={'MinCapacity':0,'MaxCapacity':0})
    process.kill();process.wait(timeout=10)
    clock=time.time()
    force(database,'open',clock-125*60)
    force(database,'close',clock-95*60)
    emulator(executable=os.environ.get('AWS_MOCK_APPLICATION_SCALING_BINARY'))
    wait(lambda:due(database,'open')>clock and due(database,'close')>clock)
    # The most recent opening was five minutes ago, after the close 35 minutes ago.
    assert count(ecs)==1 and target(api)['MinCapacity']==1


def test_schedule_length_uses_application_scaling_model_limit(emulator):
    _,endpoint,database,ecs,api=start(emulator)
    api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=5)
    expression='cron(0 0 1 JAN ? '+','.join(str(year) for year in range(2030,2100))+')'
    assert len(expression)>256
    put(api,Schedule=expression)
    assert actions(api)[0]['Schedule']==expression and due(database)>time.time()
    too_long='cron(0 0 1 JAN ? '+','.join(['2099']*330)+')'
    error('ValidationException',lambda **kw:put(api,**kw),Schedule=too_long)
    assert actions(api)[0]['Schedule']==expression
