import json
import shutil
import subprocess
from pathlib import Path

import pytest
import requests
from test_ec2_network import start
from test_ec2_secondary_network import addresses
from test_instances import ec2_client, vm_tools, wait_application


@pytest.mark.parametrize('version', ['5.100.0', '6.74.0'])
def test_terraform_secondary_eip_traffic_import_change_drift_restart_destroy(emulator, vm_tools, tmp_path, version):
    process, endpoint, database = start(emulator, vm_tools)
    ec2 = ec2_client(endpoint)
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/ec2-secondary-eip', work)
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
        return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}

    run('init', '-lockfile=readonly')
    try:
        run('apply', '-auto-approve')
        original = output()
        identities = [json.loads(wait_application(g['PublicIpAddress'], ec2, g['InstanceId']))['identity'] for g in original['guests']]
        with requests.Session() as session:
            session.trust_env = False

            def check(secondary=99, swap=False):
                session.close()  # Verify new connections against the current association.
                current = output()
                for field in ['guests', 'addresses', 'allocations']:
                    assert current[field] == original[field]
                for guest in original['guests']:
                    addresses(session, guest, sync=True)
                for n, public in enumerate(original['addresses']):
                    owner = 1-n if swap else n
                    private = f'10.96.{owner}.{secondary}'
                    reply = session.get(f'http://{public}:8080/', timeout=10).json()
                    assert reply['identity'] == identities[owner] and reply['local'] == private
                    binding = ec2.describe_addresses(AllocationIds=[original['allocations'][n]])['Addresses'][0]
                    assert binding['PrivateIpAddress'] == private
                    assert binding['InstanceId'] == original['guests'][owner]['InstanceId']
                    assert addresses(session, original['guests'][owner])['public'][public] == private

            check()
            assert 'No changes' in run('plan', '-detailed-exitcode')
            subprocess.check_call([terraform, 'state', 'rm', 'aws_eip_association.app[0]'], cwd=work, stdout=subprocess.DEVNULL)
            run('import', 'aws_eip_association.app[0]', original['associations'][0])
            run('apply', '-auto-approve')
            check()
            variables.append('-var=secondary=100')
            run('apply', '-auto-approve'); check(100)
            assert 'No changes' in run('plan', '-detailed-exitcode')
            variables.append('-var=swap=true')
            run('apply', '-auto-approve'); check(100, True)
            ec2.disassociate_address(AssociationId=output()['associations'][0])
            run('apply', '-auto-approve'); check(100, True)
            process.kill(); process.wait(timeout=15); start(emulator, vm_tools)
            for guest, identity in zip(original['guests'], identities):
                assert json.loads(wait_application(guest['PublicIpAddress'], ec2, guest['InstanceId']))['identity'] == identity
            check(100, True)
            assert 'No changes' in run('plan', '-detailed-exitcode')
        run('destroy', '-auto-approve')
        assert not ec2.describe_addresses()['Addresses']
        assert not ec2.describe_network_interfaces()['NetworkInterfaces']
        assert not ec2.describe_volumes()['Volumes']
        assert not list(database.with_suffix('.ec2').iterdir())
    finally:
        for address in ec2.describe_addresses()['Addresses']:
            if 'AssociationId' in address:
                ec2.disassociate_address(AssociationId=address['AssociationId'])
        instances = [i['InstanceId'] for r in ec2.describe_instances()['Reservations'] for i in r['Instances'] if i['State']['Name'] != 'terminated']
        if instances:
            ec2.terminate_instances(InstanceIds=instances, Force=True)
