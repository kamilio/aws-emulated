import json
import shutil
import subprocess
from pathlib import Path

import pytest
import requests
from test_ec2_acls import client
from test_ec2_network import request, start
from test_instances import vm_tools, wait_application


@pytest.mark.parametrize('version',['6.74.0','5.100.0','6.70.0'])
def test_terraform_peer_groups_traffic_import_update_drift_restart_destroy(emulator,vm_tools,tmp_path,version):
    process,endpoint,database=start(emulator,vm_tools)
    a=client(endpoint);b=client(endpoint,account='234567890123')
    work=tmp_path/'terraform';terraform=str(Path('.tools/terraform').resolve())
    shutil.copytree('tests/terraform/ec2-peering-groups',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    if version!='6.74.0':
        path=work/'main.tf';path.write_text(path.read_text().replace('= 6.74.0','= '+version))
        lock='.terraform.lock.hcl' if version=='6.70.0' else version+'.lock.hcl'
        shutil.copyfile(Path('tests/terraform/provider-compatibility')/lock,work/'.terraform.lock.hcl')
    variables=['-var=endpoint='+endpoint]
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if args[0]!='init' else []),*args[1:]],cwd=work,text=True,capture_output=True,timeout=300)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly');run('apply','-auto-approve');before=outputs();guests=before['guests'];groups=before['groups']
    identities=[json.loads(wait_application(guest['PublicIpAddress'],ec2,guest['InstanceId']))['identity'] for ec2,guest in zip([a,b],guests)]
    with requests.Session() as session:
        session.trust_env=False
        def traffic(allowed=True):
            for protocol in ['tcp','udp','icmp'] if allowed else ['tcp']:
                reply=request(session,guests[0],'/probe?ip='+guests[1]['PrivateIpAddress']+'&transport='+protocol)
                assert ('error' not in reply)==allowed,reply
                if allowed:
                    assert reply['correct'],reply
                    if protocol!='icmp':assert reply['remote']==identities[1] and reply['source']==guests[0]['PrivateIpAddress'],reply
        traffic();assert 'No changes' in run('plan','-detailed-exitcode')
        for address,identifier in zip(['aws_vpc_security_group_ingress_rule.peer','aws_vpc_security_group_egress_rule.peer[0]','aws_vpc_security_group_egress_rule.peer[1]'],before['rules']):
            subprocess.check_call([terraform,'state','rm',address],cwd=work,stdout=subprocess.DEVNULL)
            run('import',address,identifier)
            assert 'No changes' in run('plan','-detailed-exitcode')
        variables.append('-var=alternate=true');run('apply','-auto-approve')
        assert outputs()==before
        def membership():
            row=a.describe_instances(InstanceIds=[guests[0]['InstanceId']])['Reservations'][0]['Instances'][0]
            assert [g['GroupId'] for g in row['SecurityGroups']]==[groups[1]]
            assert row['SecurityGroups']==row['NetworkInterfaces'][0]['Groups']
            assert a.describe_instance_attribute(InstanceId=guests[0]['InstanceId'],Attribute='groupSet')['Groups']==row['SecurityGroups']
            name=a.describe_security_groups(GroupIds=[groups[1]])['SecurityGroups'][0]['GroupName']
            for key,value in [('instance.group-id',groups[1]),('instance.group-name',name)]:
                assert a.describe_instances(Filters=[{'Name':key,'Values':[value]}])['Reservations'][0]['Instances'][0]['InstanceId']==guests[0]['InstanceId']
            assert not a.describe_instances(Filters=[{'Name':'instance.group-id','Values':[groups[0]]}])['Reservations']
        membership()
        traffic();assert 'No changes' in run('plan','-detailed-exitcode')
        rule=b.describe_security_group_rules(SecurityGroupRuleIds=[before['rules'][0]])['SecurityGroupRules'][0]
        assert rule['ReferencedGroupInfo']=={'GroupId':groups[1],'UserId':'123456789012','VpcId':a.describe_security_groups(GroupIds=[groups[1]])['SecurityGroups'][0]['VpcId'],'VpcPeeringConnectionId':before['peering'],'PeeringStatus':'active'}
        assert not a.describe_security_group_references(GroupId=[groups[0]])['SecurityGroupReferenceSet']
        assert a.describe_security_group_references(GroupId=[groups[1]])['SecurityGroupReferenceSet']
        # Drift in a foreign-account reference is repaired without replacing the rule or guest.
        b.modify_security_group_rules(GroupId=groups[2],SecurityGroupRules=[{'SecurityGroupRuleId':before['rules'][0],'SecurityGroupRule':{'IpProtocol':'-1','ReferencedGroupId':groups[0]}}])
        traffic(False)
        plan=run('plan');assert '0 to add, 1 to change, 0 to destroy' in plan,plan
        run('apply','-auto-approve');traffic();assert outputs()==before
        process.kill();process.wait(timeout=15);start(emulator,vm_tools)
        assert [json.loads(wait_application(guest['PublicIpAddress'],ec2,guest['InstanceId']))['identity'] for ec2,guest in zip([a,b],guests)]==identities
        membership()
        traffic();assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    for ec2 in [a,b]:
        assert not ec2.describe_network_interfaces()['NetworkInterfaces']
        assert not ec2.describe_volumes()['Volumes']
    assert not list(database.with_suffix('.ec2').iterdir())
