"""Private-zone Terraform lifecycle with independent Route 53 and EC2 stores."""
import json
import shutil
import subprocess
from pathlib import Path

import pytest
from test_discovered_logs import services
from test_route53_discovered_vpcs import independent
from test_route53_dns import query, values


@pytest.mark.parametrize('version', ['6.74.0','5.100.0'])
def test_private_dns_with_independent_ec2(independent, services, tmp_path, monkeypatch, version):
    api, ec2, source, target, _, host, port = independent
    temporary=tmp_path.parent/'terraform-tmp';temporary.mkdir(exist_ok=True)
    monkeypatch.setenv('TMPDIR',str(temporary))
    work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/route53-private',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    if version=='5.100.0':
        config=work/'main.tf';config.write_text(config.read_text().replace('= 6.74.0','= 5.100.0'))
        shutil.copyfile('tests/terraform/provider-compatibility/5.100.0.lock.hcl',work/'.terraform.lock.hcl')
    terraform=str(Path('.tools/terraform').resolve())
    variables=['-var=endpoints='+json.dumps(services.endpoints)]
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if args[0]!='init' else []),*args[1:]],cwd=work,text=True,capture_output=True,timeout=300)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    def output():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    first=output();assert first['selected']==first['zone']
    def check(other,address,ttl):
        assert api.get_hosted_zone(Id=first['zone'])['VPCs']==[
            {'VPCId':first['primary'],'VPCRegion':'us-east-1'},
            {'VPCId':other,'VPCRegion':'eu-west-1'}]
        answer=query(host,port,'app.independent.internal',tcp=True)
        assert values(answer)=={address} and answer.answer[0].ttl==ttl
    check(first['other'][0],'192.0.2.10',60)
    assert 'No changes' in run('plan','-detailed-exitcode')
    for resource,identifier in [('aws_route53_zone.app',first['zone']),('aws_route53_zone_association.other',first['association']),('aws_route53_record.app',first['zone']+'_app.independent.internal_A')]:
        subprocess.check_call([terraform,'state','rm',resource],cwd=work,stdout=subprocess.DEVNULL)
        run('import',resource,identifier)
        assert 'No changes' in run('plan','-detailed-exitcode')
    variables += ['-var=revision=two','-var=replacement=true','-var=ttl=120']
    run('apply','-auto-approve')
    check(first['other'][1],'192.0.2.20',120)
    assert api.get_hosted_zone(Id=first['zone'])['HostedZone']['Config']['Comment']=='Private DNS two'
    assert api.list_tags_for_resource(ResourceType='hostedzone',ResourceId=first['zone'])['ResourceTagSet']['Tags']==[{'Key':'Revision','Value':'two'}]
    assert 'No changes' in run('plan','-detailed-exitcode')
    for name,process in [('ec2',target),('route53',source)]:
        process.kill();process.wait(timeout=15)
        services(name,*(['--dns-bind',f'{host}:{port}'] if name=='route53' else []))
    check(first['other'][1],'192.0.2.20',120)
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert api.list_hosted_zones()['HostedZones']==[]
    assert first['primary'] not in {v['VpcId'] for v in ec2.describe_vpcs()['Vpcs']}
