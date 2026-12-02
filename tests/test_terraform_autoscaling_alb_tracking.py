import json
import os
import shutil
import sqlite3
import subprocess
import time
from pathlib import Path

import pytest
import requests

from test_autoscaling import client as scaling, wait_for
from test_elbv2 import client, free_port
from test_elbv2_metrics import dimensions, total
from test_instances import AMI, ec2_client, vm_tools
from test_cloudwatch_metrics import client as cloudwatch
from test_applicationautoscaling_tracking import pair
from test_applicationautoscaling_policy import repeat
from test_discovered_logs import services
from test_service_discovery import publish


@pytest.mark.parametrize('independent',[False,True],ids=['combined','independent'])
@pytest.mark.parametrize('version,idle', [('5.100.0', False), ('6.70.0', False), ('6.74.0', False), ('6.74.0', True)])
def test_terraform_actual_alb_requests_scale_guests_import_restart_destroy(emulator, vm_tools, tmp_path, version, idle, independent, services):
    binary = os.environ.get('AWS_MOCK_ELBV2_CLOUDWATCH_BINARY')
    qemu, qemu_img, image = vm_tools
    args=('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}')
    if independent:
        binary=os.environ.get('AWS_MOCK_AUTOSCALING_BINARY')
        if not binary:pytest.skip('Set AWS_MOCK_AUTOSCALING_BINARY')
        ep,ee,ed=services('ec2',*args)
        cp,ce,cd=services('cloudwatch')
        lp,le,ld=services('elasticloadbalancing')
        process,endpoint,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=binary)
        services.endpoints['autoscaling']=endpoint;publish(tmp_path,services.endpoints)
    else:
        process,endpoint,database=emulator(*args,executable=binary)
        ee=ce=le=endpoint;ed=cd=ld=database
    api,asg,cw,ec2=client(le),scaling(endpoint),cloudwatch(ce),ec2_client(ee)
    def restart():
        nonlocal process,ep,lp,cp
        process.kill();process.wait(timeout=15);process,_,_=emulator(executable=binary)
        if independent:
            cp.kill();cp.wait(timeout=15);cp,_,_=services('cloudwatch')
            lp.kill();lp.wait(timeout=15);lp,_,_=services('elasticloadbalancing')
            ep.kill();ep.wait(timeout=15);ep,_,_=services('ec2',*args)
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/autoscaling-alb-tracking', work)
    if version != '6.70.0':
        path = work / 'main.tf'; path.write_text(path.read_text().replace('= 6.70.0', '= ' + version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility') / (version + '.lock.hcl'), work / '.terraform.lock.hcl')
    port = free_port(); variables = ['-var=endpoint=' + endpoint, f'-var=listener_port={port}']
    if independent:variables+=['-var=service_endpoints='+json.dumps({'ec2':ee,'cloudwatch':ce,'autoscaling':endpoint,'elasticloadbalancing':le})]
    def run(*args, configured=True):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *(variables if configured else []), *args[1:]], cwd=work, text=True, capture_output=True, timeout=300)
        assert result.returncode == 0, (result.stdout + result.stderr)[-12000:]
        return result.stdout
    def output():
        return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    run('init', '-lockfile=readonly', configured=False)
    run('apply', '-auto-approve')
    values = output(); tg = values['target_group_arn']; arn = values['policy_arn']; group_name = values['group_name']
    dims = dimensions({'LoadBalancerArn': values['load_balancer_arn']}, tg)
    def group(): return asg.describe_auto_scaling_groups(AutoScalingGroupNames=[group_name])['AutoScalingGroups'][0]
    def ready(count):
        return wait_for(lambda: api.describe_target_health(TargetGroupArn=tg)['TargetHealthDescriptions'], lambda rows: len(rows) == count and all(r['TargetHealth']['State'] == 'healthy' for r in rows), timeout=180)
    ready(1)
    # The initial guest also observes policy warmup. Advance its saved deadline,
    # as below for scaled-out guests, instead of waiting ten minutes in each run.
    with sqlite3.connect(database) as db:
        db.execute("UPDATE autoscaling_groups SET internal=json_set(internal,'$.memberWarmups',json(?)) WHERE name=?", (json.dumps({i['InstanceId']: 0 for i in group()['Instances']}), group_name))
    assert total(cw, dims) == 0  # Guest readiness probes are excluded.
    assert 'No changes' in run('plan', '-detailed-exitcode')
    subprocess.run([terraform, 'state', 'rm', 'aws_autoscaling_policy.requests'], cwd=work, check=True, capture_output=True)
    run('import', 'aws_autoscaling_policy.requests', group_name + '/' + values['policy_name'])
    assert 'No changes' in run('plan', '-detailed-exitcode')
    session = requests.Session(); session.trust_env = False
    url = f'http://{values["address"]}:{port}'
    def traffic(periods, requests_per_period):
        # Compress elapsed minute windows; every measurement comes from real guest HTTP traffic.
        anchor = int(time.time() // 60) * 60
        for period in range(periods, 0, -1):
            for _ in range(requests_per_period):
                response = session.get(url, timeout=10)
                assert response.status_code == 200 and response.text.strip() == 'version-one'
            with sqlite3.connect(ld) as db:
                db.execute('UPDATE elbv2_request_counts SET slot=? WHERE target_group=? AND slot>=?', (anchor - period * 60, tg, anchor))
    if idle:
        # Every bucket was staged by the running collector with no client traffic.
        # Compress fifteen idle minutes without inserting CloudWatch measurements.
        anchor = int(time.time() // 60) * 60
        def staged():
            with sqlite3.connect(ld) as db:
                return db.execute('SELECT COUNT(*) FROM elbv2_request_counts WHERE target_group=? AND slot>=?', (tg, anchor)).fetchone()[0]
        for period in range(15, 0, -1):
            wait_for(staged, bool)
            with sqlite3.connect(ld) as db:
                db.execute('UPDATE elbv2_request_counts SET slot=? WHERE target_group=? AND slot>=?', (anchor - period * 60, tg, anchor))
        wait_for(group, lambda g: g['DesiredCapacity'] == 0 and not g['Instances'], timeout=180)
        assert pair(cw, arn)['low']['StateValue'] == 'ALARM'
        assert total(cw, dims) == 0
        assert 'No changes' in run('plan', '-detailed-exitcode')
        restart()
        assert group()['DesiredCapacity'] == 0 and not group()['Instances']
        assert 'No changes' in run('plan', '-detailed-exitcode')
    else:
        traffic(3, 8)
        wait_for(group, lambda g: g['DesiredCapacity'] == 2)
        ready(2)
        members = wait_for(group, lambda g: len(g['Instances']) == 2 and all(i['LifecycleState'] == 'InService' for i in g['Instances']), timeout=180)['Instances']
        ids = {i['InstanceId'] for i in members}
        assert all('PublicIpAddress' not in i for r in ec2.describe_instances(InstanceIds=list(ids))['Reservations'] for i in r['Instances'])
        # Idle zeroes may already have returned the high alarm to OK while the
        # second guest boots. Its recorded transition proves the request breach.
        high = pair(cw, arn)['high']['AlarmName']
        history = cw.describe_alarm_history(AlarmName=high, HistoryItemType='StateUpdate')['AlarmHistoryItems']
        assert any(json.loads(row['HistoryData'])['newState']['stateValue'] == 'ALARM' for row in history)
        assert 'No changes' in run('plan', '-detailed-exitcode')
        # Raising the target prepares a low-load decision while preserving capacity and policy identity.
        variables += ['-var=target=100', '-var=warmup=0', '-var=enabled=false']
        run('apply', '-auto-approve')
        assert output() == values and group()['DesiredCapacity'] == 2
        restart()
        ready(2)
        assert {i['InstanceId'] for i in group()['Instances']} == ids
        assert 'No changes' in run('plan', '-detailed-exitcode')
        # Saved health can briefly precede restored guest networking. Wait for real
        # responses, as in the ordinary ASG/ALB restart fixture; retries also count.
        def serving():
            try:
                if all(session.get(url, timeout=3).status_code == 200 for _ in range(4)):
                    return True
            except requests.RequestException:
                pass
            time.sleep(1)
            return False
        wait_for(serving, bool, timeout=150)
        ready(2)
        traffic(15, 1)
        wait_for(lambda: pair(cw, arn)['low']['StateValue'], lambda state: state == 'ALARM')
        # Existing warmups persist across policy changes and restart; advance their deadlines.
        with sqlite3.connect(database) as db:
            db.execute("UPDATE autoscaling_groups SET internal=json_set(internal,'$.memberWarmups',json(?)) WHERE name=?", (json.dumps({iid: 0 for iid in ids}), group_name))
        variables[-1] = '-var=enabled=true'
        run('apply', '-auto-approve')
        repeat(cd)
        wait_for(group, lambda g: g['DesiredCapacity'] == 1 and len(g['Instances']) == 1, timeout=180)
        ready(1)
        assert 'No changes' in run('plan', '-detailed-exitcode')
        assert session.get(url, timeout=10).text.strip() == 'version-one'
    run('destroy', '-auto-approve')
    assert not asg.describe_auto_scaling_groups()['AutoScalingGroups']
    wait_for(lambda:cw.describe_alarms()['MetricAlarms'],lambda rows:not rows)
    assert not api.describe_load_balancers()['LoadBalancers'] and not api.describe_target_groups()['TargetGroups']
    assert not ec2.describe_network_interfaces()['NetworkInterfaces'] and not ec2.describe_volumes()['Volumes']
    with sqlite3.connect(ld) as db:
        assert db.execute('SELECT COUNT(*) FROM elbv2_request_counts').fetchone()[0] == 0
        assert db.execute('SELECT COUNT(*) FROM elbv2_metric_pending').fetchone()[0] == 0
    assert not list(ed.with_suffix('.ec2').iterdir())
    session.close()
