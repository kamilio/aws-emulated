import json
import shutil
import subprocess
from pathlib import Path

import pytest
import requests
from test_ec2_network import start
from test_ec2_secondary_network import addresses, probe
from test_instances import ec2_client, vm_tools, wait_application


@pytest.mark.parametrize('version', ['5.100.0', '6.74.0'])
def test_terraform_secondary_ip_traffic_import_update_drift_restart_destroy(emulator, vm_tools, tmp_path, version):
    process, endpoint, database = start(emulator, vm_tools)
    ec2 = ec2_client(endpoint)
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/ec2-secondary-ip', work)
    shutil.copyfile('tests/terraform/ec2-network/user-data.sh', work / 'user-data.sh')
    shutil.copyfile(Path('tests/terraform/provider-compatibility') / (version + '.lock.hcl'), work / '.terraform.lock.hcl')
    main = work / 'main.tf'
    main.write_text(main.read_text().replace('= 6.74.0', '= ' + version))
    variables = ['-var=endpoint=' + endpoint]

    def run(*args):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *(variables if args[0] != 'init' else []), *args[1:]], cwd=work, capture_output=True, text=True, timeout=300)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout

    def output():
        return json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work))['guests']['value']

    run('init', '-lockfile=readonly')
    try:
        run('apply', '-auto-approve')
        guests = output()
        identities = [json.loads(wait_application(g['PublicIpAddress'], ec2, g['InstanceId']))['identity'] for g in guests]
        with requests.Session() as session:
            session.trust_env = False

            def traffic():
                for g in guests:
                    info = addresses(session, g, sync=True)
                    assert set(info['assigned']) == {g['PrivateIpAddress'], g['secondary']}
                for source, target in [guests, guests[::-1]]:
                    for protocol in ['tcp', 'udp', 'icmp']:
                        probe(session, source, target['secondary'], protocol, source_ip=source['secondary'])

            traffic()
            assert 'No changes' in run('plan', '-detailed-exitcode')
            subprocess.check_call([terraform, 'state', 'rm', 'aws_instance.app[0]'], cwd=work, stdout=subprocess.DEVNULL)
            run('import', 'aws_instance.app[0]', guests[0]['InstanceId'])
            assert 'No changes' in run('plan', '-detailed-exitcode')
            before = guests
            variables.append('-var=secondary=109')
            run('apply', '-auto-approve')
            guests = output()
            assert [g['InstanceId'] for g in guests] == [g['InstanceId'] for g in before]
            traffic()
            # Old addresses remain configured in Linux; they must stop routing.
            probe(session, guests[0], before[1]['secondary'], allowed=False)
            probe(session, guests[0], guests[1]['secondary'], source_ip=before[0]['secondary'], allowed=False)
            assert 'No changes' in run('plan', '-detailed-exitcode')
            info = addresses(session, guests[0])
            ec2.unassign_private_ip_addresses(NetworkInterfaceId=info['interface'], PrivateIpAddresses=[guests[0]['secondary']])
            run('apply', '-auto-approve')
            traffic()
            process.kill(); process.wait(timeout=15); start(emulator, vm_tools)
            for g, identity in zip(guests, identities):
                assert json.loads(wait_application(g['PublicIpAddress'], ec2, g['InstanceId']))['identity'] == identity
            traffic()
            assert 'No changes' in run('plan', '-detailed-exitcode')
        run('destroy', '-auto-approve')
        assert not ec2.describe_network_interfaces()['NetworkInterfaces']
        assert not ec2.describe_volumes()['Volumes']
        assert not list(database.with_suffix('.ec2').iterdir())
    finally:
        # Stop any native guests if an assertion interrupts Terraform teardown.
        instances = [i['InstanceId'] for r in ec2.describe_instances()['Reservations'] for i in r['Instances'] if i['State']['Name'] != 'terminated']
        if instances:
            ec2.terminate_instances(InstanceIds=instances, Force=True)
