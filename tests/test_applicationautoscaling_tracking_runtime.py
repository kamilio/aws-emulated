import json
import os
import sqlite3
import time

import pytest

from test_applicationautoscaling import SCOPE, count
from test_applicationautoscaling_runtime import service
from test_applicationautoscaling_schedule import wait
from test_applicationautoscaling_policy import activities, repeat
from test_applicationautoscaling_policy_runtime import expire
from test_applicationautoscaling_tracking import tracking, custom, points, pair
from test_ecs_runtime import runtime, docker, empty
from test_ecs_service_runtime import running
from test_ecs_services import settled
from test_iam_service_linked import client
from test_discovered_logs import services
from test_service_discovery import publish

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1', reason='Requires Docker and cached Python 3.11 Lambda image')


def replace(database, cw, value, name='Requests', periods=15):
    # Seed a completed observation window without waiting fifteen minutes for each scenario.
    with sqlite3.connect(database) as db:
        db.execute("DELETE FROM cloudwatch_samples WHERE metric IN (SELECT id FROM cloudwatch_metrics WHERE namespace='TrackingTests' AND name=?)", [name])
    if value is not None: points(cw, value, name, periods)


def test_real_tasks_multiple_tracking_policies_agreement_rounding_cooldowns_and_restart(runtime, emulator):
    process, endpoint, database, owner = runtime
    ecs = client(endpoint, 'ecs'); api = client(endpoint, 'application-autoscaling'); cw = client(endpoint, 'cloudwatch')
    service(ecs); api.register_scalable_target(**SCOPE, MinCapacity=1, MaxCapacity=8)
    ecs.update_service(cluster='app', service='web', desiredCount=2); settled(ecs)
    cpu = tracking(api, 'cpu', CustomizedMetricSpecification=custom())['PolicyARN']
    memory = tracking(api, 'memory', CustomizedMetricSpecification=custom('Memory'))['PolicyARN']
    points(cw, 75, periods=3); points(cw, 80, 'Memory', periods=3)
    wait(lambda: count(ecs) == 4); settled(ecs)
    assert len(running(ecs)) == 4
    before = {v['taskArn']: v['containers'][0]['runtimeId'] for v in running(ecs)}
    response = docker('exec', next(iter(before.values())), 'python3', '-c', "import urllib.request;print(urllib.request.urlopen('http://127.0.0.1:8080').status)")
    assert response.strip() == '200'
    process.kill(); process.wait(timeout=15); emulator(executable=os.environ.get('AWS_MOCK_ECS_BINARY'))
    settled(ecs)
    assert {v['taskArn']: v['containers'][0]['runtimeId'] for v in running(ecs)} == before
    repeat(database); time.sleep(1.5); assert count(ecs) == 4
    # A low CPU metric cannot scale in while the other tracking metric is missing.
    replace(database, cw, None, 'Memory'); replace(database, cw, 25)
    expire(database)
    wait(lambda: pair(cw, cpu)['low']['StateValue'] == 'ALARM')
    wait(lambda: pair(cw, memory)['low']['StateValue'] == 'INSUFFICIENT_DATA')
    before = len(activities(api, IncludeNotScaledActivities=True))
    repeat(database); wait(lambda: len(activities(api, IncludeNotScaledActivities=True)) > before)
    assert count(ecs) == 4
    # Both policies agree, but memory permits only one removal: ceil(4 * 35/50) = 3.
    replace(database, cw, 35, 'Memory')
    wait(lambda: count(ecs) == 3); settled(ecs)
    assert len(running(ecs)) == 3
    replace(database, cw, 10); replace(database, cw, 10, 'Memory')
    repeat(database); time.sleep(1.5); assert count(ecs) == 3
    # Scale-out interrupts the scale-in cooldown and starts from actual running capacity.
    replace(database, cw, 100, periods=3)
    wait(lambda: count(ecs) == 6); settled(ecs)
    assert len(running(ecs)) == 6
    api.register_scalable_target(**SCOPE, SuspendedState={'DynamicScalingOutSuspended': True})
    replace(database, cw, 200, periods=3)
    repeat(database); time.sleep(1.5); assert count(ecs) == 6
    api.register_scalable_target(**SCOPE, SuspendedState={'DynamicScalingOutSuspended': False})
    repeat(database); wait(lambda: count(ecs) == 8); settled(ecs)
    assert len(running(ecs)) == 8
    # A policy with scale-in disabled is excluded from agreement, even with missing data.
    tracking(api, 'cpu', CustomizedMetricSpecification=custom(), DisableScaleIn=True)
    replace(database, cw, None)
    wait(lambda: pair(cw, cpu)['high']['StateValue'] == 'INSUFFICIENT_DATA')
    expire(database); repeat(database); wait(lambda: count(ecs) == 2); settled(ecs)
    assert len(running(ecs)) == 2
    api.deregister_scalable_target(**SCOPE)
    assert cw.describe_alarms()['MetricAlarms'] == []
    ecs.delete_service(cluster='app', service='web', force=True); settled(ecs, inactive=True); empty(owner)


@pytest.mark.parametrize('independent',[False,True],ids=['combined','independent'])
def test_predefined_memory_metric_scales_from_real_container_load_over_three_minutes(runtime,emulator,services,tmp_path,independent):
    from test_ecs_metrics import service as workload
    process, endpoint, _, owner = runtime
    cloudwatch_endpoint=endpoint
    if independent:
        _,cloudwatch_endpoint,_=services('cloudwatch')
        services.endpoints.update({'ecs':endpoint,'application-autoscaling':endpoint})
        publish(tmp_path,services.endpoints)
        process.terminate();process.wait(timeout=15)
        emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=os.environ.get('AWS_MOCK_ECS_BINARY'))
    ecs = client(endpoint, 'ecs'); api = client(endpoint, 'application-autoscaling'); cw = client(cloudwatch_endpoint, 'cloudwatch')
    native = workload(ecs)
    api.register_scalable_target(**SCOPE, MinCapacity=1, MaxCapacity=2)
    arn = tracking(api, TargetValue=20, DisableScaleIn=True,
        PredefinedMetricSpecification={'PredefinedMetricType': 'ECSServiceAverageMemoryUtilization'})['PolicyARN']
    docker('exec', native, 'touch', '/load-high')
    deadline = time.monotonic() + 300
    while count(ecs) != 2 and time.monotonic() < deadline: time.sleep(.5)
    assert count(ecs) == 2, pair(cw, arn)
    settled(ecs)
    assert len(running(ecs)) == 2
    high = pair(cw, arn)['high']
    assert high['Namespace'] == 'AWS/ECS' and high['MetricName'] == 'MemoryUtilization'
    assert high['EvaluationPeriods'] == 3 and high['Period'] == 60
    history = cw.describe_alarm_history(AlarmName=high['AlarmName'], HistoryItemType='StateUpdate')['AlarmHistoryItems']
    assert any(json.loads(v['HistoryData'])['newState']['stateValue'] == 'ALARM' for v in history)
    assert len(activities(api)) == 1
    api.deregister_scalable_target(**SCOPE)
    ecs.delete_service(cluster='app', service='web', force=True); settled(ecs, inactive=True); empty(owner)


def test_tracking_decision_and_alarm_delivery_roll_back_together_then_recover(runtime, emulator):
    process, endpoint, database, owner = runtime
    ecs = client(endpoint, 'ecs'); api = client(endpoint, 'application-autoscaling'); cw = client(endpoint, 'cloudwatch')
    service(ecs); api.register_scalable_target(**SCOPE, MinCapacity=2, MaxCapacity=5); settled(ecs)
    tracking(api, CustomizedMetricSpecification=custom())
    before = activities(api)
    with sqlite3.connect(database) as db:
        db.execute("""CREATE TRIGGER fail_tracking_capacity BEFORE UPDATE OF document ON ecs_services
            WHEN json_extract(NEW.document,'$.desiredCount')<>2
            BEGIN SELECT RAISE(FAIL,'injected tracking capacity failure'); END""")
    points(cw, 75, periods=3)
    deadline = time.monotonic()+30
    while time.monotonic() < deadline:
        with sqlite3.connect(database) as db:
            row = db.execute('SELECT last_error FROM cloudwatch_alarm_actions WHERE last_error IS NOT NULL').fetchone()
        if row: break
        time.sleep(.1)
    else: raise AssertionError('Alarm did not attempt the failed capacity update')
    assert row[0] == 'InternalError: Database operation failed'
    assert 'injected tracking capacity failure' in database.with_name('server.log').read_text()
    assert count(ecs) == 2 and activities(api) == before
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM application_scaling_decisions').fetchone()[0] == 0
        assert db.execute("SELECT movement FROM application_scaling_policies").fetchone()[0] == '{}'
    native = {v['taskArn']: v['containers'][0]['runtimeId'] for v in running(ecs)}
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_tracking_capacity')
    emulator(executable=os.environ.get('AWS_MOCK_ECS_BINARY'))
    wait(lambda: count(ecs) == 3); settled(ecs)
    restored = {v['taskArn']: v['containers'][0]['runtimeId'] for v in running(ecs)}
    assert len(restored) == 3 and native.items() <= restored.items()
    assert len(activities(api)) == len(before)+1
    api.deregister_scalable_target(**SCOPE)
    ecs.delete_service(cluster='app', service='web', force=True); settled(ecs, inactive=True); empty(owner)
