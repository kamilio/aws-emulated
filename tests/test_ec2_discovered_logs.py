"""Real QEMU console output reaches a separately running CloudWatch Logs API."""
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import time

import pytest

from test_discovered_logs import services, events, pending, until
from test_instances import AMI, vm_tools, ec2_client
from test_ec2_logs import launch
from test_sns import client
from test_logs_cli import cli


def arguments(vm_tools):
    qemu, image_tool, image = vm_tools
    return ['--qemu', qemu, '--qemu-img', image_tool, '--ec2-image', f'{AMI}={image}']


def test_guest_console_reaches_independent_logs_and_survives_restart(services, vm_tools):
    _, endpoint, _ = services('logs')
    logs = client(endpoint, 'logs')
    source, endpoint, database = services('ec2', *arguments(vm_tools))
    ec2 = ec2_client(endpoint)
    instance = launch(ec2)
    group = '/aws/ec2/' + instance
    path = database.with_suffix('.ec2') / instance / 'console.log'
    try:
        until(lambda: 'native-guest-stdout' in ec2.get_console_output(InstanceId=instance).get('Output', ''), timeout=120)
        first = until(lambda: [e for e in events(logs, group) if 'native-guest-stdout' in e['message']], timeout=5)
        assert len(first) == 1
        until(lambda: any('native-guest-stderr' in e['message'] for e in events(logs, group)))
        assert 'native-guest-stdout' in cli(logs.meta.endpoint_url, 'logs', 'tail', group, '--since', '1h')
        assert {e['logStreamName'] for e in events(logs, group)} == {'console'}
        assert client(logs.meta.endpoint_url, 'logs', account='111122223333').describe_log_groups()['logGroups'] == []
        with sqlite3.connect(database) as db:
            assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='logs_groups'").fetchone()
        source.kill(); source.wait(timeout=15)
        with path.open('ab') as output: output.write(b'independent-console-after-crash\n')
        _, restarted, _ = services('ec2', *arguments(vm_tools))
        assert restarted == endpoint
        assert len(until(lambda: [e for e in events(logs, group) if 'independent-console-after-crash' in e['message']])) == 1
        assert [e for e in events(logs, group) if 'native-guest-stdout' in e['message']] == first
        ec2.stop_instances(InstanceIds=[instance], Force=True)
        with path.open('ab') as output: output.write(b'final-independent-console-line')
        assert len(until(lambda: [e for e in events(logs, group) if 'final-independent-console-line' in e['message']])) == 1
    finally:
        ec2.terminate_instances(InstanceIds=[instance])


def test_scoped_console_outage_termination_reclamation_and_checkpoint_recovery(services, vm_tools):
    target, endpoint, _ = services('logs')
    logs = client(endpoint, 'logs', account='111122223333', region='eu-west-1')
    source, endpoint, database = services('ec2', *arguments(vm_tools))
    ec2 = client(endpoint, 'ec2', account='111122223333', region='eu-west-1')
    instance = launch(ec2); group = '/aws/ec2/' + instance
    path = database.with_suffix('.ec2') / instance / 'console.log'
    ec2.stop_instances(InstanceIds=[instance], Force=True)
    with path.open('ab') as output: output.write(b'\nscoped-independent-console\n')
    first = until(lambda: [e for e in events(logs, group) if 'scoped-independent-console' in e['message']])
    assert len(first) == 1
    assert client(logs.meta.endpoint_url, 'logs').describe_log_groups()['logGroups'] == []
    assert client(logs.meta.endpoint_url, 'logs', account='111122223333').describe_log_groups()['logGroups'] == []
    until(lambda: pending(database) == 0)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_checkpoint BEFORE UPDATE ON ec2_log_sources BEGIN SELECT RAISE(FAIL,'checkpoint unavailable'); END")
    with path.open('ab') as output: output.write(b'console-transaction-rollback\n')
    time.sleep(1.3)
    assert not any('console-transaction-rollback' in e['message'] for e in events(logs, group))
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT 1 FROM native_log_deliveries WHERE events LIKE '%console-transaction-rollback%'").fetchone()
        db.execute('DROP TRIGGER fail_checkpoint')
    assert len(until(lambda: [e for e in events(logs, group) if 'console-transaction-rollback' in e['message']])) == 1
    until(lambda: pending(database) == 0)
    target.terminate(); assert target.wait(timeout=20) == 0
    payload = b'~' * (2 * 1024 * 1024 + 123) + ('界' * 100000).encode() + b'\nlast-queued-console\n'
    with path.open('ab') as output: output.write(payload)
    until(lambda: path.stat().st_blocks * 512 <= 1024 * 1024 + 65536 + 8192, timeout=30)
    console_tail = ec2.get_console_output(InstanceId=instance)['Output']
    ec2.terminate_instances(InstanceIds=[instance])
    assert not path.exists()
    archive = database.with_suffix('.ec2-logs') / (instance + '.log')
    assert archive.exists()
    assert ec2.get_console_output(InstanceId=instance)['Output'] == console_tail
    source.kill(); source.wait(timeout=15)
    source, _, _ = services('ec2', *arguments(vm_tools), discovery=False)
    services('logs')
    time.sleep(1.3)
    assert pending(database) > 0
    assert not any('last-queued-console' in e['message'] for e in events(logs, group))
    source.terminate(); assert source.wait(timeout=20) == 0
    services('ec2', *arguments(vm_tools))
    until(lambda: any('last-queued-console' in e['message'] for e in events(logs, group)), timeout=45)
    received = events(logs, group)
    assert sum(e['message'].count('~') for e in received) == 2 * 1024 * 1024 + 123
    assert sum(e['message'].count('界') for e in received) == 100000
    assert not any('\x00' in e['message'] or '\ufffd' in e['message'] for e in received)
    assert [e for e in received if 'scoped-independent-console' in e['message']] == first
    until(lambda: pending(database) == 0)
    assert ec2.get_console_output(InstanceId=instance)['Output'] == console_tail


@pytest.mark.parametrize('version', ['6.74.0', '5.100.0'])
def test_terraform_guest_and_console_logs_use_independent_services(services, vm_tools, tmp_path, version):
    import shutil
    from test_instances import wait_application
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    logs_process, logs_endpoint, _ = services('logs')
    source, endpoint, database = services('ec2', *arguments(vm_tools))
    ec2 = ec2_client(endpoint); logs = client(logs_endpoint, 'logs')
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/instance', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    main = work / 'main.tf'
    main.write_text(main.read_text().replace('= 6.70.0', '= ' + version))
    shutil.copyfile('tests/terraform/provider-compatibility/' + version + '.lock.hcl', work / '.terraform.lock.hcl')
    script = work / 'user-data.sh'
    script.write_text(script.read_text().replace('cat > /etc/systemd', 'echo terraform-independent-console\ncat /proc/sys/kernel/random/uuid >> /srv/app/index.html\ncat > /etc/systemd'))
    env = {**os.environ, 'TF_VAR_endpoint': endpoint, 'TMPDIR': str(Path('.work').resolve()), 'CHECKPOINT_DISABLE': '1'}

    def run(*args):
        result = subprocess.run([terraform, *args], cwd=work, env=env, text=True, capture_output=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout

    run('init', '-input=false', '-no-color', '-lockfile=readonly')
    run('apply', '-input=false', '-no-color', '-auto-approve')
    outputs = json.loads(run('output', '-json'))
    instance = outputs['instance_id']['value']; ip = outputs['public_ip']['value']
    group = '/aws/ec2/' + instance
    application = wait_application(ip, ec2, instance)
    assert len(application.splitlines()[1]) == 36
    first = until(lambda: [e for e in events(logs, group) if 'terraform-independent-console' in e['message']])
    assert len(first) == 1
    assert 'No changes' in run('plan', '-input=false', '-no-color', '-detailed-exitcode')
    run('state', 'rm', 'aws_instance.app')
    run('import', '-input=false', '-no-color', 'aws_instance.app', instance)
    # Import also exposes inherited volume tags as explicit root-device tags.
    run('plan', '-input=false', '-no-color', '-out=import.plan')
    imported = json.loads(run('show', '-json', 'import.plan'))
    changed = [r for r in imported['resource_changes'] if r['change']['actions'] != ['no-op']]
    for resource in changed:
        change = resource['change']
        assert resource['address'] == 'aws_instance.app' and change['actions'] == ['update']
        assert change['after']['user_data_replace_on_change'] is False
        assert {key for key in change['before'].keys() | change['after'].keys() if change['before'].get(key) != change['after'].get(key)} == {'user_data_replace_on_change', 'root_block_device'}
        before, after = change['before']['root_block_device'], change['after']['root_block_device']
        assert len(before) == len(after) == 1
        assert {key for key in before[0].keys() | after[0].keys() if before[0].get(key) != after[0].get(key)} == {'tags'}
        assert before[0]['tags'] == {'Environment': 'local'} and after[0]['tags'] == {}
    if changed: run('apply', '-input=false', '-no-color', 'import.plan')
    assert wait_application(ip, ec2, instance) == application
    assert 'No changes' in run('plan', '-input=false', '-no-color', '-detailed-exitcode')
    main.write_text(main.read_text().replace('rust-terraform-guest', 'updated-terraform-guest'))
    run('apply', '-input=false', '-no-color', '-auto-approve')
    assert wait_application(ip, ec2, instance) == application
    # Restart both services normally; the guest must retain its disk data.
    source.terminate(); assert source.wait(timeout=25) == 0
    logs_process.terminate(); assert logs_process.wait(timeout=20) == 0
    services('logs'); services('ec2', *arguments(vm_tools))
    assert 'No changes' in run('plan', '-input=false', '-no-color', '-detailed-exitcode')
    assert wait_application(ip, ec2, instance) == application
    assert [e for e in events(logs, group) if 'terraform-independent-console' in e['message']] == first
    with (database.with_suffix('.ec2') / instance / 'console.log').open('ab') as output:
        output.write(b'after-terraform-independent-restart\n')
    until(lambda: any('after-terraform-independent-restart' in e['message'] for e in events(logs, group)))
    run('destroy', '-input=false', '-no-color', '-auto-approve')
    until(lambda: pending(database) == 0)
    assert ec2.describe_instances(InstanceIds=[instance])['Reservations'][0]['Instances'][0]['State']['Name'] == 'terminated'
    assert [e for e in events(logs, group) if 'terraform-independent-console' in e['message']] == first
