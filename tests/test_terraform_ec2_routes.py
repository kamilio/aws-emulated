import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

from test_ec2_routes import routes
from test_instances import ec2_client


@pytest.mark.parametrize('version,ipv6', [('6.74.0',False),('5.100.0',False),('6.70.0',False),('6.74.0',True),('5.100.0',True)])
def test_imported_local_route_replacement_restore_restart_and_destroy(emulator, tmp_path, version, ipv6):
    binary = os.environ.get('AWS_MOCK_EC2_ROUTES_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    ec2 = ec2_client(endpoint)
    work = tmp_path/'terraform'
    terraform = str(Path('.tools/terraform').resolve())
    shutil.copytree('tests/terraform/ec2-routes', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    if version != '6.74.0':
        path = work/'main.tf'; path.write_text(path.read_text().replace('= 6.74.0', '= '+version))
        lock = '.terraform.lock.hcl' if version == '6.70.0' else version+'.lock.hcl'
        shutil.copyfile(Path('tests/terraform/provider-compatibility')/lock, work/'.terraform.lock.hcl')
    variables = ['-var=endpoint='+endpoint, '-var=ipv6='+str(ipv6).lower()]
    def run(*args):
        result = subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if args[0]!='init' else []),*args[1:]], cwd=work, text=True, capture_output=True, timeout=180)
        assert result.returncode == 0, result.stdout+result.stderr
        return result.stdout
    def output(name):return json.loads(subprocess.check_output([terraform,'output','-json',name], cwd=work))
    run('init','-lockfile=readonly'); run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    table, interfaces, vpc = output('table'), output('interfaces'), output('vpc')
    cidrs = output('cidrs')
    variables += ['-var=manage_local=true']
    # Local routes already exist in AWS; adopt one through the provider's import path.
    run('import','aws_route.local[0]',table+'_'+cidrs['local'])
    run('apply','-auto-approve')
    before = output('ids')
    assert 'No changes' in run('plan','-detailed-exitcode')
    for restore, index in [(False,0), (False,1), (True,1), (False,0)]:
        variables = ['-var=endpoint='+endpoint,'-var=ipv6='+str(ipv6).lower(),'-var=manage_local=true','-var=restore_local='+str(restore).lower(),'-var=target_index='+str(index)]
        run('apply','-auto-approve')
        assert output('ids') == before
        current = routes(ec2, table, ipv6)
        local, subnet = current[cidrs['local']], current[cidrs['subnet']]
        assert local['Origin'] == 'CreateRouteTable' and subnet['Origin'] == 'CreateRoute'
        assert local['State'] == subnet['State'] == 'active'
        assert local.get('GatewayId') == ('local' if restore else None)
        assert local.get('NetworkInterfaceId') == (None if restore else interfaces[index])
        assert subnet['NetworkInterfaceId'] == interfaces[index]
        assert 'No changes' in run('plan','-detailed-exitcode')
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    assert routes(ec2, table, ipv6) == current
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert not ec2.describe_route_tables(Filters=[{'Name':'vpc-id','Values':[vpc]}])['RouteTables']
    assert not ec2.describe_network_interfaces(Filters=[{'Name':'vpc-id','Values':[vpc]}])['NetworkInterfaces']
