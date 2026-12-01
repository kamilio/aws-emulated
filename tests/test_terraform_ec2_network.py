import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
import requests
from test_instances import AMI,ec2_client,vm_tools,wait_application
from test_ec2_network import check_pair,request
from test_route53 import client as route53
from test_ec2_ipv6_network import check_ipv6,wait_ipv6


@pytest.mark.parametrize('version,ipv6',[('6.74.0',False),('5.100.0',False),('6.70.0',False),('6.74.0',True)])
def test_terraform_private_guest_network_dns_import_and_recovery(emulator,vm_tools,tmp_path,version,ipv6):
    qemu,qemu_img,image=vm_tools
    def start():
        return emulator('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}','--dns-bind','127.0.0.1:0',executable=os.environ.get('AWS_MOCK_EC2_ROUTE53_BINARY'))
    process,endpoint,database=start();ec2=ec2_client(endpoint)
    work=tmp_path/'terraform';terraform=str(Path('.tools/terraform').resolve())
    shutil.copytree('tests/terraform/ec2-network',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    if version!='6.74.0':
        main=work/'main.tf';main.write_text(main.read_text().replace('= 6.74.0','= '+version))
        lock='.terraform.lock.hcl' if version=='6.70.0' else version+'.lock.hcl'
        shutil.copyfile(Path('tests/terraform/provider-compatibility')/lock,work/'.terraform.lock.hcl')
    variables=['-var=endpoint='+endpoint,'-var=ipv6='+str(ipv6).lower()]
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if args[0]!='init' else []),*args[1:]],cwd=work,text=True,capture_output=True,timeout=300)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    before=outputs()
    guests=[dict(node,identity=json.loads(wait_application(node['PublicIpAddress'],ec2,node['InstanceId']))['identity']) for node in before['nodes'].values()]
    def probes():
        check_pair(guests)
        with requests.Session() as session:
            session.trust_env=False
            if ipv6:
                for guest in guests:wait_ipv6(session,guest,[guest['ipv6']])
                check_ipv6(session,guests)
            for source,target in [guests,guests[::-1]]:
                for protocol in ['tcp','udp','icmp']:
                    reply=request(session,source,'/probe?ip='+target['hostname']+'&transport='+protocol)
                    assert 'error' not in reply and reply['correct'],reply
                    if protocol!='icmp':assert reply['remote']==target['identity'] and reply['source']==source['PrivateIpAddress'],reply
    probes();assert 'No changes' in run('plan','-detailed-exitcode')
    subprocess.check_call([terraform,'state','rm','aws_route53_record.app["one"]'],cwd=work,stdout=subprocess.DEVNULL)
    run('import','aws_route53_record.app["one"]',before['zone_id']+'_one.network.internal_A')
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=deployment=updated'];run('apply','-auto-approve')
    assert outputs()==before
    probes();assert 'No changes' in run('plan','-detailed-exitcode')
    # Import the actual group rule and ACL before changing live traffic policy.
    for address, identifier in [('aws_vpc_security_group_ingress_rule.private[0]',before['private_rule_id']),('aws_network_acl.app',before['network_acl_id'])]:
        subprocess.check_call([terraform,'state','rm',address],cwd=work,stdout=subprocess.DEVNULL)
        run('import',address,identifier)
    assert 'No changes' in run('plan','-detailed-exitcode')
    with requests.Session() as session:
        session.trust_env=False
        source,target=guests
        def stream():return request(session,source,'/stream?ip='+target['PrivateIpAddress'])
        def probe(allowed,transport='tcp'):
            result=request(session,source,'/probe?ip='+target['PrivateIpAddress']+'&transport='+transport)
            assert ('error' not in result)==allowed,result
            if allowed:assert result['correct'],result
            if ipv6:
                result=request(session,source,'/probe?ip='+target['ipv6']+'&transport='+transport)
                assert ('error' not in result)==allowed,result
                if allowed:assert result['correct'],result
        first=stream();assert first['remote']==target['identity'],first
        run('apply','-auto-approve','-var=private_reference=false')
        assert stream()==first
        probe(False)
        assert outputs()['private_rule_id']==before['private_rule_id']
        assert 'No changes' in run('plan','-detailed-exitcode','-var=private_reference=false')
        run('apply','-auto-approve')
        probe(True)
        run('apply','-auto-approve','-var=private_access=false')
        assert stream()==first
        probe(False)
        assert 'No changes' in run('plan','-detailed-exitcode','-var=private_access=false')
        run('apply','-auto-approve')
        probe(True)
        run('apply','-auto-approve','-var=block_private_tcp=true')
        assert 'error' in stream()
        probe(False);probe(True,'udp');probe(True,'icmp')
        assert 'No changes' in run('plan','-detailed-exitcode','-var=block_private_tcp=true')
        run('apply','-auto-approve')
        probe(True)
    assert outputs()['nodes']==before['nodes']
    process.kill();process.wait(timeout=15);start()
    for guest in guests:assert json.loads(wait_application(guest['PublicIpAddress'],ec2,guest['InstanceId']))['identity']==guest['identity']
    probes();assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert not ec2.describe_volumes()['Volumes'] and not ec2.describe_network_interfaces()['NetworkInterfaces']
    assert not list(database.with_suffix('.ec2').iterdir())
    assert route53(endpoint).get_hosted_zone_count()['HostedZoneCount']==0
