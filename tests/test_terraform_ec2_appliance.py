import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
import requests
from test_ec2_network import check_pair, request
from test_instances import AMI, ec2_client, vm_tools, wait_application


@pytest.mark.parametrize('version', ['6.74.0', '5.100.0', '6.70.0'])
def test_terraform_appliance_routes_live_updates_import_and_recovery(emulator, vm_tools, tmp_path, version):
    qemu, qemu_img, image = vm_tools
    def start():
        return emulator('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}',executable=os.environ.get('AWS_MOCK_EC2_ROUTES_BINARY'))
    process, endpoint, database = start(); ec2 = ec2_client(endpoint)
    work = tmp_path/'terraform'; terraform = str(Path('.tools/terraform').resolve())
    shutil.copytree('tests/terraform/ec2-appliance',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    if version != '6.74.0':
        path = work/'main.tf'; path.write_text(path.read_text().replace('= 6.74.0', '= '+version))
        lock = '.terraform.lock.hcl' if version == '6.70.0' else version+'.lock.hcl'
        shutil.copyfile(Path('tests/terraform/provider-compatibility')/lock,work/'.terraform.lock.hcl')
    variables = ['-var=endpoint='+endpoint]
    def run(*args):
        result = subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if args[0]!='init' else []),*args[1:]],cwd=work,text=True,capture_output=True,timeout=300)
        assert result.returncode == 0, result.stdout+result.stderr
        return result.stdout
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly'); run('apply','-auto-approve')
    before = outputs()
    guests = [dict(node,identity=json.loads(wait_application(node['PublicIpAddress'],ec2,node['InstanceId']))['identity']) for node in before['guests']]
    check_pair(guests[:2]); assert 'No changes' in run('plan','-detailed-exitcode')
    # Current provider schemas expose instance IDs as computed attributes. Adopt
    # an SDK-created instance target through its resolved network interface.
    ec2.replace_route(RouteTableId=before['tables'][0], DestinationCidrBlock='10.96.1.0/24', InstanceId=guests[2]['InstanceId'])
    subprocess.check_call([terraform,'state','rm','aws_route.appliance[0]'],cwd=work,stdout=subprocess.DEVNULL)
    run('import','aws_route.appliance[0]',before['tables'][0]+'_10.96.1.0/24')
    assert 'No changes' in run('plan','-detailed-exitcode')
    # Refresh observes a direct primary-ENI change through the instance resource too.
    appliance = ec2.describe_instances(InstanceIds=[guests[2]['InstanceId']])['Reservations'][0]['Instances'][0]
    ec2.modify_network_interface_attribute(NetworkInterfaceId=appliance['NetworkInterfaces'][0]['NetworkInterfaceId'], SourceDestCheck={'Value':True})
    drift = run('plan')
    assert '1 to change' in drift and '0 to add' in drift and '0 to destroy' in drift, drift
    run('apply','-auto-approve'); check_pair(guests[:2])
    assert 'No changes' in run('plan','-detailed-exitcode')
    with requests.Session() as session:
        session.trust_env = False
        assert request(session,guests[2],'/')['forwarded'] > 0
        for setting in ['appliance_check','unavailable_target']:
            run('apply','-auto-approve','-var='+setting+'=true')
            result = request(session,guests[0],'/probe?ip='+guests[1]['PrivateIpAddress'])
            assert 'error' in result, result
            assert outputs() == before
            assert 'No changes' in run('plan','-detailed-exitcode','-var='+setting+'=true')
            run('apply','-auto-approve')
            check_pair(guests[:2]); assert outputs() == before
            assert 'No changes' in run('plan','-detailed-exitcode')
    process.kill(); process.wait(timeout=15); start()
    for guest in guests:
        assert json.loads(wait_application(guest['PublicIpAddress'],ec2,guest['InstanceId']))['identity'] == guest['identity']
    check_pair(guests[:2]); assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert not ec2.describe_volumes()['Volumes'] and not ec2.describe_network_interfaces()['NetworkInterfaces']
    assert not list(database.with_suffix('.ec2').iterdir())
