import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_instances import ec2_client


@pytest.mark.parametrize('version', ['6.74.0','5.100.0','6.70.0'])
def test_terraform_tracking_import_update_refresh_restart_and_destroy(emulator, tmp_path, version):
    binary = os.environ.get('AWS_MOCK_EC2_TRACKING_BINARY')
    process, endpoint, _ = emulator(executable=binary); ec2 = ec2_client(endpoint)
    work = tmp_path/'terraform'; terraform = str(Path('.tools/terraform').resolve())
    shutil.copytree('tests/terraform/ec2-tracking',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    if version != '6.74.0':
        path = work/'main.tf'; path.write_text(path.read_text().replace('= 6.74.0','= '+version))
        lock = '.terraform.lock.hcl' if version == '6.70.0' else version+'.lock.hcl'
        shutil.copyfile(Path('tests/terraform/provider-compatibility')/lock,work/'.terraform.lock.hcl')
    interface_timeouts = version != '5.100.0'
    if not interface_timeouts:
        # Provider 5 supports this block on launch templates, but not ENI resources.
        path = work/'main.tf'
        path.write_text(path.read_text().replace('  connection_tracking_specification {\n    tcp_established_timeout = var.tcp_timeout\n  }\n',''))
    variables = ['-var=endpoint='+endpoint]
    def run(*args):
        result = subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if args[0]!='init' else []),*args[1:]],cwd=work,text=True,capture_output=True,timeout=300)
        assert result.returncode == 0, result.stdout+result.stderr
        return result.stdout
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    before = outputs()
    def read():return ec2.describe_network_interfaces(NetworkInterfaceIds=[before['interface']])['NetworkInterfaces'][0]['ConnectionTrackingConfiguration']
    assert read() == {'TcpEstablishedTimeout':60 if interface_timeouts else 432000,'UdpTimeout':30,'UdpStreamTimeout':180}
    assert 'No changes' in run('plan','-detailed-exitcode')
    for address, identifier in [('aws_network_interface.app',before['interface']),('aws_launch_template.app',before['template'])]:
        subprocess.check_call([terraform,'state','rm',address],cwd=work,stdout=subprocess.DEVNULL)
        run('import',address,identifier)
        assert 'No changes' in run('plan','-detailed-exitcode')
    # Omitted fields remain computed; a direct API update is retained by refresh.
    ec2.modify_network_interface_attribute(NetworkInterfaceId=before['interface'],ConnectionTrackingSpecification={'TcpEstablishedTimeout':120,'UdpTimeout':55})
    drift = run('plan')
    if interface_timeouts:assert '1 to change' in drift and '0 to add' in drift and '0 to destroy' in drift, drift
    else:assert 'No changes' in drift
    run('apply','-auto-approve')
    assert read() == {'TcpEstablishedTimeout':60 if interface_timeouts else 120,'UdpTimeout':55,'UdpStreamTimeout':180}
    run('apply','-auto-approve','-var=tcp_timeout=90')
    assert outputs() == before
    assert read()['TcpEstablishedTimeout'] == (90 if interface_timeouts else 120)
    latest = ec2.describe_launch_template_versions(LaunchTemplateId=before['template'],Versions=['$Latest'])['LaunchTemplateVersions'][0]['LaunchTemplateData']
    assert latest['NetworkInterfaces'][0]['ConnectionTrackingSpecification'] == {'TcpEstablishedTimeout':90,'UdpTimeout':45,'UdpStreamTimeout':90}
    assert 'No changes' in run('plan','-detailed-exitcode','-var=tcp_timeout=90')
    process.kill();process.wait(timeout=15);emulator(executable=binary)
    assert 'No changes' in run('plan','-detailed-exitcode','-var=tcp_timeout=90')
    run('destroy','-auto-approve','-var=tcp_timeout=90')
    assert not ec2.describe_network_interfaces()['NetworkInterfaces']
    assert not ec2.describe_launch_templates()['LaunchTemplates']
