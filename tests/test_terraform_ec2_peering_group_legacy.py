import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_ec2_acls import client


@pytest.mark.parametrize('version',['6.74.0','5.100.0','6.70.0'])
def test_terraform_legacy_and_inline_peer_rules_import_update_restart_destroy(emulator,tmp_path,version):
    binary=os.environ.get('AWS_MOCK_EC2_BINARY');process,endpoint,_=emulator(executable=binary)
    a=client(endpoint);b=client(endpoint,account='234567890123')
    work=tmp_path/'terraform';terraform=str(Path('.tools/terraform').resolve())
    shutil.copytree('tests/terraform/ec2-peering-group-legacy',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    if version!='6.74.0':
        path=work/'main.tf';path.write_text(path.read_text().replace('= 6.74.0','= '+version))
        lock='.terraform.lock.hcl' if version=='6.70.0' else version+'.lock.hcl'
        shutil.copyfile(Path('tests/terraform/provider-compatibility')/lock,work/'.terraform.lock.hcl')
    variables=['-var=endpoint='+endpoint]
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if args[0]!='init' else []),*args[1:]],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly');run('apply','-auto-approve');before=outputs();groups=before['groups']
    def rules():return [next(r for r in b.describe_security_group_rules(Filters=[{'Name':'group-id','Values':[group]}])['SecurityGroupRules'] if not r['IsEgress']) for group in groups[2:]]
    original=rules()
    assert all(r['ReferencedGroupInfo']['GroupId']==groups[0] and r['ReferencedGroupInfo']['PeeringStatus']=='active' for r in original)
    assert 'No changes' in run('plan','-detailed-exitcode')
    for address,identifier in [('aws_security_group.inline_peer',groups[3]),('aws_security_group_rule.peer',groups[2]+'_ingress_tcp_8080_8080_123456789012/'+groups[0])]:
        subprocess.check_call([terraform,'state','rm',address],cwd=work,stdout=subprocess.DEVNULL)
        run('import',address,identifier)
        assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=label=updated'];run('apply','-auto-approve')
    assert all(r['Description']=='updated' for r in rules())
    variables+=['-var=alternate=true'];run('apply','-auto-approve')
    assert outputs()==before
    changed=rules()
    assert all(r['ReferencedGroupInfo']['GroupId']==groups[1] and r['ReferencedGroupInfo']['UserId']=='123456789012' for r in changed)
    # These older resource forms revoke/re-authorize when their source changes.
    assert all(old['SecurityGroupRuleId']!=new['SecurityGroupRuleId'] for old,new in zip(original,changed))
    assert not a.describe_security_group_references(GroupId=[groups[0]])['SecurityGroupReferenceSet']
    assert len(a.describe_security_group_references(GroupId=[groups[1]])['SecurityGroupReferenceSet'])==1
    assert 'No changes' in run('plan','-detailed-exitcode')
    process.kill();process.wait(timeout=15);emulator(executable=binary)
    assert rules()==changed
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    for ec2 in [a,b]:assert all(group['GroupName']=='default' for group in ec2.describe_security_groups()['SecurityGroups'])
