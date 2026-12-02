import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_autoscaling import client, wait_for
from test_discovered_logs import services
from test_service_discovery import publish
from test_instances import ec2_client
from test_autoscaling_policies import policies
from test_cloudwatch_metrics import client as cloudwatch


@pytest.mark.parametrize('independent', [False, True], ids=['combined', 'independent'])
@pytest.mark.parametrize('version', ['5.100.0', '6.70.0', '6.74.0'])
def test_terraform_step_policy_import_update_type_switch_restart_destroy(emulator, tmp_path, version, independent, services):
    binary = os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY')
    if independent:
        binary = os.environ.get('AWS_MOCK_AUTOSCALING_BINARY')
        if not binary: pytest.skip('Set AWS_MOCK_AUTOSCALING_BINARY for standalone Auto Scaling')
        ep, ee, _ = services('ec2')
        cp, ce, _ = services('cloudwatch')
        process, endpoint, _ = emulator('--service-endpoints', str(tmp_path/'endpoints.json'), executable=binary)
        services.endpoints['autoscaling'] = endpoint; publish(tmp_path, services.endpoints)
    else:
        process, endpoint, _ = emulator(executable=binary)
        ee = ce = endpoint
    api, cw = client(endpoint), cloudwatch(ce)
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/autoscaling-step', work)
    if version != '6.70.0':
        path = work / 'main.tf'; path.write_text(path.read_text().replace('= 6.70.0', '= ' + version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility') / (version + '.lock.hcl'), work / '.terraform.lock.hcl')
    base_variables = ['-var=endpoint=' + endpoint]
    if independent: base_variables += ['-var=service_endpoints=' + json.dumps({'ec2':ee,'cloudwatch':ce,'autoscaling':endpoint})]
    variables = list(base_variables)
    def run(*args, configured=True):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *(variables if configured else []), *args[1:]], cwd=work, text=True, capture_output=True, timeout=300)
        assert result.returncode == 0, (result.stdout + result.stderr)[-12000:]
        return result.stdout
    def output():
        return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    run('init', '-lockfile=readonly', configured=False)
    run('apply', '-auto-approve')
    values = output()
    assert policies(api)[0]['Alarms'][0]['AlarmName'] == 'policy-requests'
    assert 'No changes' in run('plan', '-detailed-exitcode')
    subprocess.run([terraform, 'state', 'rm', 'aws_autoscaling_policy.app'], cwd=work, check=True, capture_output=True)
    run('import', 'aws_autoscaling_policy.app', values['group'] + '/' + values['policy'])
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables += ['-var=aggregation=Maximum', '-var=adjustment=3', '-var=boundary=5', '-var=warmup=0', '-var=enabled=false']
    run('apply', '-auto-approve')
    assert output() == values
    row = policies(api)[0]
    assert row['PolicyType'] == 'StepScaling' and row['Enabled'] is False
    assert row['EstimatedInstanceWarmup'] == 0 and row['MetricAggregationType'] == 'Maximum'
    assert row['StepAdjustments'] == [{'MetricIntervalLowerBound': 0, 'MetricIntervalUpperBound': 5, 'ScalingAdjustment': 3}, {'MetricIntervalLowerBound': 5, 'ScalingAdjustment': 4}]
    assert 'No changes' in run('plan', '-detailed-exitcode')
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    if independent:
        ep.kill(); ep.wait(timeout=15); services('ec2')
        cp.kill(); cp.wait(timeout=15); services('cloudwatch')
    api, cw = client(endpoint), cloudwatch(ce)
    assert policies(api)[0] == row
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables = [*base_variables, '-var=kind=SimpleScaling', '-var=adjustment=2']
    run('apply', '-auto-approve')
    assert output() == values
    row = policies(api)[0]
    assert row['PolicyType'] == 'SimpleScaling' and row['ScalingAdjustment'] == 2
    assert 'StepAdjustments' not in row and 'EstimatedInstanceWarmup' not in row
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables = list(base_variables)
    run('apply', '-auto-approve')
    assert output() == values and policies(api)[0]['PolicyType'] == 'StepScaling'
    assert 'No changes' in run('plan', '-detailed-exitcode')
    api.delete_policy(PolicyName=values['arn'])
    wait_for(lambda: cw.describe_alarms()['MetricAlarms'][0]['AlarmActions'], lambda actions: not actions)
    run('apply', '-auto-approve')
    assert output()['arn'] != values['arn']
    assert cw.describe_alarms()['MetricAlarms'][0]['AlarmActions'] == [output()['arn']]
    assert 'No changes' in run('plan', '-detailed-exitcode')
    run('destroy', '-auto-approve')
    assert not policies(api) and not api.describe_auto_scaling_groups()['AutoScalingGroups'] and not cw.describe_alarms()['MetricAlarms']
    assert not ec2_client(ee).describe_vpcs(Filters=[{'Name':'is-default','Values':['false']}])['Vpcs']
