import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_ec2_acls import client
from test_ec2_peering import read
from test_instances import vm_tools


@pytest.mark.parametrize('native',[False,True],ids=['api','guests'])
@pytest.mark.parametrize('version',['6.74.0','5.100.0','6.70.0'])
def test_terraform_peering_cross_scope_import_update_restart_destroy(emulator,tmp_path,version,request,native):
    binary=os.environ.get('AWS_MOCK_EC2_BINARY')
    arguments=[]
    if native:
        from test_instances import AMI, wait_application
        qemu,qemu_img,image=request.getfixturevalue('vm_tools')
        arguments=['--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}']
    process,endpoint,database=emulator(*arguments,executable=binary)
    a=client(endpoint);b=client(endpoint,account='234567890123',region='us-west-2')
    work=tmp_path/'terraform';terraform=str(Path('.tools/terraform').resolve())
    shutil.copytree('tests/terraform/ec2-peering'+('-traffic' if native else ''),work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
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
    run('init','-lockfile=readonly');run('apply','-auto-approve');before=outputs();identifier=before['peering']
    def traffic(public=False):
        if not native:return
        import requests
        from test_ec2_network import request as guest_request
        guests=before['guests']
        identities=[]
        for ec2,guest in zip([a,b],guests):identities.append(json.loads(wait_application(guest['PublicIpAddress'],ec2,guest['InstanceId']))['identity'])
        with requests.Session() as session:
            session.trust_env=False
            for i in range(2):
                targets = [(guests[1-i]['PrivateIpAddress'], ['tcp','udp','icmp']), (guests[1-i]['PrivateDnsName'], ['tcp','udp'])]
                if public: targets.append((guests[1-i]['PublicDnsName'], ['tcp','udp']))
                for target, protocols in targets:
                    for protocol in protocols:
                        reply=guest_request(session,guests[i],'/probe?ip='+target+'&transport='+protocol)
                        assert 'error' not in reply and reply['correct'],reply
                        if protocol!='icmp':assert reply['remote']==identities[1-i] and reply['source']==guests[i]['PrivateIpAddress'],reply
        return identities
    identities=traffic()
    assert 'No changes' in run('plan','-detailed-exitcode')
    for address,value in [('aws_vpc_peering_connection.app',identifier),('aws_vpc_peering_connection_accepter.app',identifier),('aws_vpc_peering_connection_options.requester',identifier),('aws_vpc_peering_connection_options.accepter',identifier),('aws_route.requester',before['tables'][0]+'_10.62.0.0/16'),('aws_route.accepter',before['tables'][1]+'_10.61.0.0/16')]:
        subprocess.check_call([terraform,'state','rm',address],cwd=work,stdout=subprocess.DEVNULL)
        run('import',address,value)
        if address == 'aws_vpc_peering_connection_accepter.app':
            # auto_accept is configuration-only; the provider cannot import it.
            plan=run('plan')
            assert '+ auto_accept' in plan and '0 to add, 1 to change, 0 to destroy' in plan,plan
            run('apply','-auto-approve')
            assert outputs()==before
        assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=dns=true','-var=label=updated'];run('apply','-auto-approve')
    for ec2,side in [(a,'requester'),(b,'accepter')]:
        state=read(ec2,identifier)
        assert state['Tags']==[{'Key':'Name','Value':side+'-updated'}]
        assert state['RequesterVpcInfo']['PeeringOptions']['AllowDnsResolutionFromRemoteVpc']
        assert state['AccepterVpcInfo']['PeeringOptions']['AllowDnsResolutionFromRemoteVpc']
    assert outputs()==before
    assert traffic(public=True)==identities
    if native:
        b.modify_vpc_peering_connection_options(VpcPeeringConnectionId=identifier, AccepterPeeringConnectionOptions={'AllowDnsResolutionFromRemoteVpc':False})
        assert not read(b,identifier)['AccepterVpcInfo']['PeeringOptions']['AllowDnsResolutionFromRemoteVpc']
        run('apply','-auto-approve')
        assert read(b,identifier)['AccepterVpcInfo']['PeeringOptions']['AllowDnsResolutionFromRemoteVpc']
        assert outputs()==before and traffic(public=True)==identities
        assert 'No changes' in run('plan','-detailed-exitcode')
    process.kill();process.wait(timeout=15);emulator(executable=binary)
    assert traffic(public=True)==identities
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    for ec2 in [a,b]:assert read(ec2,identifier)['Status']['Code']=='deleted'
    if native:
        for ec2 in [a,b]:
            assert not ec2.describe_network_interfaces()['NetworkInterfaces']
            assert not ec2.describe_volumes()['Volumes']
        assert not list(database.with_suffix('.ec2').iterdir())
