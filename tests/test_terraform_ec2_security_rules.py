import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_instances import ec2_client


@pytest.mark.parametrize('version', ['6.74.0', '5.100.0', '6.70.0'])
def test_security_rules_import_protocol_updates_and_restart(emulator, tmp_path, version):
    binary = os.environ.get('AWS_MOCK_EC2_RULES_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    ec2 = ec2_client(endpoint)
    work = tmp_path/'terraform'
    terraform = str(Path('.tools/terraform').resolve())
    shutil.copytree('tests/terraform/ec2-security-rules', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    if version != '6.74.0':
        path = work/'main.tf';path.write_text(path.read_text().replace('= 6.74.0', '= '+version))
        lock = '.terraform.lock.hcl' if version == '6.70.0' else version+'.lock.hcl'
        shutil.copyfile(Path('tests/terraform/provider-compatibility')/lock, work/'.terraform.lock.hcl')
    variables = ['-var=endpoint='+endpoint]
    def run(*args):
        result = subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if args[0]!='init' else []),*args[1:]], cwd=work, text=True, capture_output=True, timeout=180)
        assert result.returncode == 0, result.stdout+result.stderr
        return result.stdout
    def output(name):return json.loads(subprocess.check_output([terraform,'output','-json',name], cwd=work))
    def ids():return output('ids')
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    before = ids()
    assert 'No changes' in run('plan','-detailed-exitcode')
    for address, identifier in dict(before, **output('legacy_imports')).items():
        subprocess.check_call([terraform,'state','rm',address],cwd=work,stdout=subprocess.DEVNULL)
        run('import',address,identifier)
    # Import cannot recover the configured numeric alias or explicit ICMPv6 -1 ports.
    # One in-place apply restores those provider preferences without changing IDs.
    imported = run('plan')
    assert 'No changes' in imported or ('0 to add' in imported and '0 to destroy' in imported), imported
    run('apply','-auto-approve')
    assert ids() == before
    assert 'No changes' in run('plan','-detailed-exitcode')
    group = output('modern_group')
    def rules():return {r['SecurityGroupRuleId']:r for r in ec2.describe_security_group_rules(Filters=[{'Name':'group-id','Values':[group]}])['SecurityGroupRules']}
    initial_rules = rules()
    for description in ['description only', '', None, 'restored']:
        (work/'descriptions.auto.tfvars.json').write_text(json.dumps({'description':description}))
        run('apply','-auto-approve')
        assert ids() == before
        current = rules()
        assert current.keys() == initial_rules.keys()
        for identifier, rule in current.items():
            assert {k:v for k,v in rule.items() if k!='Description'} == {k:v for k,v in initial_rules[identifier].items() if k!='Description'}
            if 'Description' in initial_rules[identifier]:
                assert rule.get('Description','') == (description or ''), rule
        assert 'No changes' in run('plan','-detailed-exitcode')
    (work/'descriptions.auto.tfvars.json').unlink()
    for protocol in ['17','-1','47','6']:
        variables = ['-var=endpoint='+endpoint,'-var=protocol='+protocol,'-var=cidr=10.98.2.0/24','-var=description=updated']
        run('apply','-auto-approve')
        assert ids() == before
        rule = ec2.describe_security_group_rules(SecurityGroupRuleIds=[before['aws_vpc_security_group_ingress_rule.ipv4']])['SecurityGroupRules'][0]
        assert rule['IpProtocol'] == {'6':'tcp','17':'udp'}.get(protocol, protocol)
        assert rule['CidrIpv4'] == '10.98.2.0/24' and rule['Description'] == 'updated'
        if protocol in ['-1','47']:assert 'FromPort' not in rule and 'ToPort' not in rule
        else:assert rule['FromPort'] == rule['ToPort'] == 443
        assert 'No changes' in run('plan','-detailed-exitcode')
    process.kill();process.wait(timeout=15);emulator(executable=binary)
    assert ids() == before
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert not ec2.describe_security_groups(Filters=[{'Name':'group-name','Values':['modern-rules','inline-rules']}])['SecurityGroups']
