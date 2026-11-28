import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_ec2_acls import client
from test_instances import AMI, vm_tools, wait_application


@pytest.mark.parametrize('version,native', [('6.74.0', False), ('5.100.0', False), ('6.70.0', False), ('6.74.0', True)])
def test_terraform_eip_association_import_swap_drift_restart_destroy(emulator, tmp_path, request, version, native):
    binary = os.environ.get('AWS_MOCK_EC2_BINARY')
    arguments = []
    if native:
        qemu, qemu_img, image = request.getfixturevalue('vm_tools')
        arguments = ['--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}']
    process, endpoint, database = emulator(*arguments, executable=binary)
    ec2 = client(endpoint)
    work = tmp_path / 'terraform'
    terraform = str(Path('.tools/terraform').resolve())
    shutil.copytree('tests/terraform/ec2-eip', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    if version != '6.74.0':
        path = work / 'main.tf'; path.write_text(path.read_text().replace('= 6.74.0', '= '+version))
        lock = '.terraform.lock.hcl' if version == '6.70.0' else version+'.lock.hcl'
        shutil.copyfile(Path('tests/terraform/provider-compatibility') / lock, work / '.terraform.lock.hcl')
    variables = ['-var=endpoint='+endpoint, '-var=native='+str(native).lower(), '-var=separate_bindings='+str(native).lower()]
    def run(*args):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *(variables if args[0] != 'init' else []), *args[1:]], cwd=work, text=True, capture_output=True, timeout=240)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout
    def outputs(): return {k: v['value'] for k,v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    run('init', '-lockfile=readonly'); run('apply', '-auto-approve')
    before = outputs()
    identities = {}
    def check(swapped=False):
        state = outputs()
        for key in ['allocations', 'addresses', 'interfaces', 'instances']: assert state[key] == before[key]
        for i, allocation in enumerate(state['allocations']):
            address = ec2.describe_addresses(AllocationIds=[allocation])['Addresses'][0]
            target = 1-i if swapped else i
            assert address['NetworkInterfaceId'] == state['interfaces'][target]
            if native:
                instance = state['instances'][target]
                assert address['InstanceId'] == instance
                actual = json.loads(wait_application(state['addresses'][i], ec2, instance))['identity']
                assert identities.setdefault(instance, actual) == actual
    check()
    assert 'No changes' in run('plan', '-detailed-exitcode')
    imports = [('aws_eip.inline', before['allocations'][0]), ('aws_eip.separate', before['allocations'][1]), ('aws_eip_association.app', before['association'])]
    if native:
        imports.append(('aws_eip_association.inline[0]', ec2.describe_addresses(AllocationIds=[before['allocations'][0]])['Addresses'][0]['AssociationId']))
    for resource, identifier in imports:
        subprocess.check_call([terraform, 'state', 'rm', resource], cwd=work, stdout=subprocess.DEVNULL)
        run('import', resource, identifier)
        # allow_reassociation is configuration-only; an imported association can
        # need recreation to record it. Keep the allocation and guest identities.
        run('apply', '-auto-approve'); check()
        assert 'No changes' in run('plan', '-detailed-exitcode')
    variables += ['-var=swap=true', '-var=label=updated']
    run('apply', '-auto-approve'); check(True)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    association = ec2.describe_addresses(AllocationIds=[before['allocations'][1]])['Addresses'][0]['AssociationId']
    ec2.disassociate_address(AssociationId=association)
    run('apply', '-auto-approve'); check(True)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    check(True)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    if native:
        # Preserve a concrete regression for the provider's inline reassignment
        # limitation: its stored instance ID accompanies the newly configured ENI.
        # AWS forbids those two parameters together. Separate resources above
        # complete the live lifecycle without changing allocation or guest IDs.
        subprocess.check_call([terraform, 'state', 'rm', 'aws_eip_association.inline[0]'], cwd=work, stdout=subprocess.DEVNULL)
        variables = [v for v in variables if not v.startswith(('-var=separate_bindings=', '-var=swap='))]
        variables += ['-var=separate_bindings=false', '-var=swap=false']
        result = subprocess.run([terraform, 'apply', '-input=false', '-no-color', *variables, '-auto-approve'], cwd=work, text=True, capture_output=True, timeout=240)
        assert result.returncode != 0 and 'InvalidParameterCombination' in result.stderr, result.stdout + result.stderr
        assert outputs()['instances'] == before['instances']
    run('destroy', '-auto-approve')
    assert not ec2.describe_addresses()['Addresses']
    assert not ec2.describe_network_interfaces(Filters=[{'Name': 'network-interface-id', 'Values': before['interfaces']}])['NetworkInterfaces']
    if native:
        assert all(i['State']['Name'] == 'terminated' for r in ec2.describe_instances(InstanceIds=before['instances'])['Reservations'] for i in r['Instances'])
        assert not list(database.with_suffix('.ec2').iterdir())
