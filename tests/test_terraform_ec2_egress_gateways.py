import json
import shutil
import subprocess
from pathlib import Path

import pytest

from test_ec2_defaults import open_emulator


@pytest.mark.parametrize('version', ['6.74.0', '5.100.0'])
def test_gateway_import_tags_route_updates_drift_restart_destroy(emulator, tmp_path, version):
    process, endpoint, _, ec2 = open_emulator(emulator)
    work = tmp_path/'terraform'; terraform = str(Path('.tools/terraform').resolve())
    shutil.copytree('tests/terraform/ec2-egress-gateways', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    if version != '6.74.0':
        main = work/'main.tf'; main.write_text(main.read_text().replace('= 6.74.0', '= '+version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'), work/'.terraform.lock.hcl')
    variables = ['-var=endpoint='+endpoint]
    def run(*args):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *(variables if args[0] != 'init' else []), *args[1:]], cwd=work, text=True, capture_output=True, timeout=180)
        assert result.returncode == 0, result.stdout+result.stderr
        return result.stdout
    def output(name): return json.loads(subprocess.check_output([terraform, 'output', '-json', name], cwd=work))
    def route(): return next(r for r in ec2.describe_route_tables(RouteTableIds=[output('table')])['RouteTables'][0]['Routes'] if r.get('DestinationIpv6CidrBlock') == '::/0')
    run('init', '-lockfile=readonly'); run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    ids = output('gateways'); vpc = output('vpc')
    for address, identifier in [('aws_egress_only_internet_gateway.app[0]', ids[0]), ('aws_route.egress', output('table')+'_::/0')]:
        subprocess.run([terraform, 'state', 'rm', address], cwd=work, check=True, capture_output=True)
        run('import', address, identifier)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables += ['-var=environment=staging', '-var=target_index=1']
    run('apply', '-auto-approve'); assert output('gateways') == ids
    assert route()['EgressOnlyInternetGatewayId'] == ids[1]
    gateway = ec2.describe_egress_only_internet_gateways(EgressOnlyInternetGatewayIds=[ids[1]])['EgressOnlyInternetGateways'][0]
    assert {t['Key']: t['Value'] for t in gateway['Tags']} == {'Project': 'local-ipv6', 'Environment': 'staging', 'Name': 'app-1'}
    assert 'No changes' in run('plan', '-detailed-exitcode')
    ec2.delete_egress_only_internet_gateway(EgressOnlyInternetGatewayId=ids[1])
    assert route()['State'] == 'blackhole'
    run('apply', '-auto-approve'); after = output('gateways')
    assert after[0] == ids[0] and after[1] != ids[1]
    assert route()['State'] == 'active' and route()['EgressOnlyInternetGatewayId'] == after[1]
    assert 'No changes' in run('plan', '-detailed-exitcode')
    process.kill(); process.wait(timeout=15); open_emulator(emulator)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    run('destroy', '-auto-approve')
    assert not ec2.describe_egress_only_internet_gateways()['EgressOnlyInternetGateways']
    assert not ec2.describe_route_tables(Filters=[{'Name': 'vpc-id', 'Values': [vpc]}])['RouteTables']
