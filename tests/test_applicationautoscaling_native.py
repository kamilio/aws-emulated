"""Real memory-driven scaling with independent services and no host Docker."""
import json
import os
import time

import pytest

from test_applicationautoscaling import SCOPE, count
from test_applicationautoscaling_policy import activities
from test_applicationautoscaling_tracking import tracking, pair, alarms
from test_discovered_logs import services
from test_ecs_metrics import service, measured
from test_ecs_native import native, client, until
from test_ecs_native_network import podman
from test_ecs_service_runtime import running
from test_ecs_services import settled
from test_service_discovery import publish

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS_NATIVE') != '1', reason='Requires the native ECS VM runtime')


def test_shared_memory_scales_actual_tasks_through_independent_owners(native, services, tmp_path):
    process, endpoint, _, root, start = native
    peers = {name: services(name) for name in ['cloudwatch', 'iam', 'application-autoscaling']}
    services.endpoints['ecs'] = endpoint
    publish(tmp_path, services.endpoints)
    ecs = client(endpoint, 'ecs')
    cw = client(peers['cloudwatch'][1], 'cloudwatch')
    api = client(peers['application-autoscaling'][1], 'application-autoscaling')
    cid = service(ecs, timeout=900)
    api.register_scalable_target(**SCOPE, MinCapacity=1, MaxCapacity=2)
    arn = tracking(api, TargetValue=20, DisableScaleIn=True,
        PredefinedMetricSpecification={'PredefinedMetricType': 'ECSServiceAverageMemoryUtilization'})['PolicyARN']
    # Use actual tmpfs memory, with no injected metrics or altered alarm periods.
    podman(root, 'exec', cid, 'python3', '-c', "f=open('/dev/shm/load','wb'); block=b'x'*1048576; [f.write(block) for _ in range(40)]; f.close()")
    until(lambda: count(ecs) == 2, 300)
    settled(ecs)
    tasks = {task['taskArn']: task['containers'][0]['runtimeId'] for task in running(ecs)}
    assert len(tasks) == 2 and cid in tasks.values()
    high = pair(cw, arn)['high']
    assert high['Namespace'] == 'AWS/ECS' and high['MetricName'] == 'MemoryUtilization'
    assert high['EvaluationPeriods'] == 3 and high['Period'] == 60
    history = cw.describe_alarm_history(AlarmName=high['AlarmName'], HistoryItemType='StateUpdate')['AlarmHistoryItems']
    assert any(json.loads(value['HistoryData'])['newState']['stateValue'] == 'ALARM' for value in history)
    until(lambda: len(activities(api)) == 1 and activities(api)[0]['StatusCode'] == 'Successful')
    process.kill(); process.wait(timeout=15)
    for name, (peer, _, _) in peers.items():
        peer.kill(); peer.wait(timeout=15)
        services(name)
    _, restored = start()
    assert restored == endpoint
    settled(ecs)
    assert {task['taskArn']: task['containers'][0]['runtimeId'] for task in running(ecs)} == tasks
    assert len(activities(api)) == 1
    podman(root, 'exec', cid, 'rm', '/dev/shm/load')
    measured(peers['cloudwatch'][2], time.time(), lambda values: values['MemoryUtilization'] < 20)
    api.deregister_scalable_target(**SCOPE)
    until(lambda: not alarms(cw))
    ecs.delete_service(cluster='app', service='web', force=True)
    settled(ecs, inactive=True)
    until(lambda: (root / 'stopping').exists())
