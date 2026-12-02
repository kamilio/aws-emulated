import os
import json
import shutil
import subprocess
from pathlib import Path

import pytest

from test_ecs_runtime import runtime, empty
from test_ecs_services import settled
from test_ecs_service_runtime import running
from test_iam_service_linked import client
from test_applicationautoscaling import count
from test_applicationautoscaling_schedule import wait
from test_applicationautoscaling_policy import repeat
from test_applicationautoscaling_policy_runtime import expire
from test_applicationautoscaling_tracking import points, alarms
from test_discovered_logs import services, until
from test_service_discovery import publish

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1', reason='Requires Docker and cached Python 3.11 Lambda image')


@pytest.mark.parametrize('version',['6.74.0','5.100.0'])
@pytest.mark.parametrize('mode',['combined','independent','services'])
def test_terraform_tracking_managed_alarms_real_scaling_import_update_restart_and_destroy(runtime, emulator, tmp_path, services, version, mode):
    process, endpoint, database, owner = runtime
    independent=mode!='combined'
    scaling_endpoint=endpoint;scaling_database=database
    cloudwatch_endpoint=endpoint;cloudwatch_database=database
    if independent:
        cp,cloudwatch_endpoint,cloudwatch_database=services('cloudwatch')
        services.endpoints.update({'ecs':endpoint,'application-autoscaling':endpoint})
        if mode=='services':
            sp,scaling_endpoint,scaling_database=services('application-autoscaling')
        publish(tmp_path,services.endpoints)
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
            text=True, capture_output=True, timeout=180)
        assert result.returncode == 0, result.stdout+result.stderr
        return result.stdout
    variables = ['-var=endpoint='+endpoint]
    run('init', '-lockfile=readonly'); run('apply', '-auto-approve', *variables)
    assert count(ecs) == 0 and len(alarms(cw)) == 2
    points(cw, 75, periods=3); wait(lambda: count(ecs) == 1); settled(ecs)
    assert len(running(ecs)) == 1
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    subprocess.run([terraform, 'state', 'rm', 'aws_appautoscaling_policy.app'], cwd=work, check=True, capture_output=True)
    run('import', *variables, 'aws_appautoscaling_policy.app', 'ecs/service/app/web/ecs:service:DesiredCount/track')
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    variables += ['-var=target=25', '-var=disable_scale_in=true']
    run('apply', '-auto-approve', *variables)
    assert len(alarms(cw)) == 1 and alarms(cw)[0]['Threshold'] == 25
    expire(scaling_database); repeat(cloudwatch_database); wait(lambda: count(ecs) == 3); settled(ecs)
    assert len(running(ecs)) == 3
    before = {v['taskArn']: v['containers'][0]['runtimeId'] for v in running(ecs)}
    process.kill(); process.wait(timeout=15)
    if independent:
        cp.kill();cp.wait(timeout=15);services('cloudwatch')
        if mode=='services':
            sp.kill();sp.wait(timeout=15);services('application-autoscaling')
    emulator(executable=os.environ.get('AWS_MOCK_ECS_BINARY'))
    settled(ecs)
    assert {v['taskArn']: v['containers'][0]['runtimeId'] for v in running(ecs)} == before
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    run('destroy', '-auto-approve', *variables)
    empty(owner)
    assert api.describe_scaling_policies(ServiceNamespace='ecs')['ScalingPolicies'] == []
    until(lambda:not alarms(cw))
