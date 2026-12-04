import os
import json
import shutil
import subprocess
from pathlib import Path

import pytest

from test_ecs_runtime import runtime, empty
from test_ecs_native import native
from test_ecs_native_network import podman
from test_ecs_services import settled
from test_ecs_service_runtime import running
from test_iam_service_linked import client
from test_applicationautoscaling import count
from test_applicationautoscaling_schedule import wait
from test_applicationautoscaling_policy import repeat
from test_applicationautoscaling_policy_runtime import expire
from test_applicationautoscaling_tracking import points, alarms
from test_discovered_logs import services, until, events
from test_service_discovery import publish

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1' and os.environ.get('AWS_MOCK_TEST_ECS_NATIVE') != '1', reason='Requires an ECS container runtime')


@pytest.mark.parametrize('version',['6.74.0','5.100.0'])
@pytest.mark.parametrize('mode',['combined','independent','services','native'])
def test_terraform_tracking_managed_alarms_real_scaling_import_update_restart_and_destroy(request, emulator, tmp_path, services, monkeypatch, version, mode):
    native_mode = mode == 'native'
    flag = 'AWS_MOCK_TEST_ECS_NATIVE' if native_mode else 'AWS_MOCK_TEST_ECS'
    if os.environ.get(flag) != '1': pytest.skip('Requires the selected ECS runtime')
    if native_mode:
        process, endpoint, _, root, launch = request.getfixturevalue('native')
        database = root.with_suffix('')
        services('iam')
    else:
        process, endpoint, database, owner = request.getfixturevalue('runtime')
    temporary = tmp_path.parent/'tf-tmp'; temporary.mkdir(exist_ok=True)
    monkeypatch.setenv('TMPDIR', str(temporary))
    independent=mode!='combined'
    scaling_endpoint=endpoint;scaling_database=database
    cloudwatch_endpoint=endpoint;cloudwatch_database=database
    if independent:
        cp,cloudwatch_endpoint,cloudwatch_database=services('cloudwatch')
        services.endpoints.update({'ecs':endpoint,'application-autoscaling':endpoint})
        if mode in ['services','native']:
            sp,scaling_endpoint,scaling_database=services('application-autoscaling')
        publish(tmp_path,services.endpoints)
        if not native_mode:
            process.terminate();process.wait(timeout=15)
            process,_,_=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=os.environ.get('AWS_MOCK_ECS_BINARY'))
    ecs = client(endpoint, 'ecs'); api = client(scaling_endpoint, 'application-autoscaling'); cw = client(cloudwatch_endpoint, 'cloudwatch')
    work = tmp_path/'terraform'; shutil.copytree('tests/terraform/applicationautoscaling-tracking', work)
    main=work/'main.tf';main.write_text(main.read_text().replace('= 6.70.0','= '+version))
    shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl',work/'.terraform.lock.hcl')
    if independent:(work/'endpoints.auto.tfvars.json').write_text(json.dumps({'service_endpoints':{'cloudwatch':cloudwatch_endpoint,'application-autoscaling':scaling_endpoint}}))
    terraform = str(Path('.tools/terraform').resolve())
    def run(*args):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *args[1:]], cwd=work,
            text=True, capture_output=True, timeout=1000 if native_mode else 180)
        assert result.returncode == 0, result.stdout+result.stderr
        return result.stdout
    variables = ['-var=endpoint='+endpoint]
    run('init', '-lockfile=readonly'); run('apply', '-auto-approve', *variables)
    assert count(ecs) == 0 and len(alarms(cw)) == 2
    points(cw, 75, periods=3); wait(lambda: count(ecs) == 1); settled(ecs, timeout=900 if native_mode else 150)
    assert len(running(ecs)) == 1
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    for resource, identifier in [('aws_appautoscaling_target.app', 'ecs/service/app/web/ecs:service:DesiredCount'), ('aws_appautoscaling_policy.app', 'ecs/service/app/web/ecs:service:DesiredCount/track')]:
        subprocess.run([terraform, 'state', 'rm', resource], cwd=work, check=True, capture_output=True)
        run('import', *variables, resource, identifier)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    variables += ['-var=target=25', '-var=disable_scale_in=true']
    run('apply', '-auto-approve', *variables)
    assert len(alarms(cw)) == 1 and alarms(cw)[0]['Threshold'] == 25
    expire(scaling_database); repeat(cloudwatch_database); wait(lambda: count(ecs) == 3); settled(ecs, timeout=900 if native_mode else 150)
    assert len(running(ecs)) == 3
    if native_mode:
        for task in running(ecs):
            assert podman(root, 'exec', task['containers'][0]['runtimeId'], 'python3', '-c', "import urllib.request;print(urllib.request.urlopen('http://127.0.0.1:8080').status)").strip() == '200'
    before = {v['taskArn']: v['containers'][0]['runtimeId'] for v in running(ecs)}
    if native_mode:
        logs = client(services.endpoints['logs'], 'logs')
        until(lambda: all(any(arn.rsplit('/', 1)[1] in event['logStreamName'] for event in events(logs, '/aws/ecs/app')) for arn in before))
        assert ecs.list_tasks(cluster='app', desiredStatus='STOPPED')['taskArns'] == []
    process.kill(); process.wait(timeout=15)
    if independent:
        cp.kill();cp.wait(timeout=15);services('cloudwatch')
        if mode in ['services','native']:
            sp.kill();sp.wait(timeout=15);services('application-autoscaling')
    if native_mode: launch()
    else: emulator(executable=os.environ.get('AWS_MOCK_ECS_BINARY'))
    settled(ecs, timeout=900 if native_mode else 150)
    assert {v['taskArn']: v['containers'][0]['runtimeId'] for v in running(ecs)} == before
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    run('destroy', '-auto-approve', *variables)
    if native_mode: until(lambda: (root/'stopping').exists(), timeout=180)
    else: empty(owner)
    assert api.describe_scaling_policies(ServiceNamespace='ecs')['ScalingPolicies'] == []
    until(lambda:not alarms(cw))
