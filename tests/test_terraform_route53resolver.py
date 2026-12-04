"""Resolver resources survive Terraform import, updates and independent restarts."""
import json
from pathlib import Path
import shutil
import subprocess

import pytest
from test_discovered_logs import services
from test_rds import client
from test_route53resolver import owned
from test_route53resolver_dns import authority, rpc
from test_route53_dns import values


@pytest.mark.parametrize('version', ['5.100.0', '6.74.0'])
@pytest.mark.parametrize('independent', [True, False], ids=['independent', 'combined'])
def test_resolver_lifecycle(emulator, services, tmp_path, version, independent, authority):
    names = ['ec2', 'route53resolver']
    if independent:
        processes = {name:services(name) for name in names}
    else:
        instance = emulator(); processes = {name:instance for name in names}
    endpoints = {name:value[1] for name,value in processes.items()}
    work = tmp_path/'terraform'; shutil.copytree('tests/terraform/route53resolver', work)
    target = authority()
    config = work/'main.tf'
    config.write_text(config.read_text().replace('= 6.74.0','= '+version).replace('port = 1053', 'port = '+str(target['target']['Port'])))
    shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    def run(*args):
        result = subprocess.run([terraform,args[0],'-input=false','-no-color',*args[1:]],
            cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode == 0,result.stdout+result.stderr
        return result.stdout+result.stderr
    variables = ['-var=service_endpoints='+json.dumps(endpoints)]
    run('init','-lockfile=readonly'); run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    ids = json.loads(subprocess.check_output([terraform,'output','-json','ids'],cwd=work))
    ec2 = client(endpoints['ec2'], 'ec2'); api = client(endpoints['route53resolver'], 'route53resolver')
    interfaces = owned(ec2); assert len(interfaces) == 2
    vpc = api.get_resolver_rule_association(ResolverRuleAssociationId=ids['aws_route53_resolver_rule_association.app'])['ResolverRuleAssociation']['VPCId']
    assert values(rpc(endpoints['route53resolver'],vpc,'terraform.corp.internal')[1]) == {'192.0.2.42'}
    for address, identifier in ids.items():
        subprocess.run([terraform,'state','rm',address],cwd=work,check=True,capture_output=True,timeout=30)
        run('import',*variables,address,identifier)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables += ['-var=environment=stage']; run('apply','-auto-approve',*variables)
    assert api.get_resolver_endpoint(ResolverEndpointId=ids['aws_route53_resolver_endpoint.outbound'])['ResolverEndpoint']['Name'] == 'resolver-stage'
    assert owned(ec2) == interfaces
    if independent:
        for name,(process,_,_) in processes.items():
            process.kill(); process.wait(timeout=10); services(name)
    else:
        process = processes['ec2'][0]; process.kill(); process.wait(timeout=10); emulator()
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    assert owned(ec2) == interfaces
    target['value'] = '192.0.2.77'
    assert values(rpc(endpoints['route53resolver'],vpc,'terraform.corp.internal')[1]) == {'192.0.2.77'}
    run('destroy','-auto-approve',*variables)
    assert owned(ec2) == [] and api.list_resolver_endpoints()['ResolverEndpoints'] == []
    assert api.list_resolver_rules()['ResolverRules'] == []
    assert api.list_resolver_rule_associations()['ResolverRuleAssociations'] == []
    assert rpc(endpoints['route53resolver'],vpc,'terraform.corp.internal')[1] is None
