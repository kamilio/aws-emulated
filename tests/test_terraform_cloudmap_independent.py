"""Ordinary Cloud Map Terraform resources span separate DNS and EC2 processes."""
import json
import shutil
import subprocess
from pathlib import Path

import pytest
from test_discovered_logs import services
from test_cloudmap_independent import independent
from test_route53_dns import query, values


@pytest.mark.parametrize('version',['6.74.0','5.100.0'])
def test_cloudmap_independent_terraform_lifecycle(independent,services,tmp_path,monkeypatch,version):
    api,r53,cp,rp,_,_,host,port=independent
    ep,_,_=services('ec2')
    temporary=tmp_path.parent/'terraform-tmp';temporary.mkdir(exist_ok=True)
    monkeypatch.setenv('TMPDIR',str(temporary))
    work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/servicediscovery',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    config=work/'main.tf'
    config.write_text(config.read_text().replace('= 6.70.0','= '+version)+'''
resource "aws_service_discovery_instance" "parallel" {
  count       = 3
  instance_id = "parallel-${count.index}"
  service_id  = aws_service_discovery_service.private.id
  attributes = {
    AWS_INSTANCE_IPV4 = "192.0.2.${30 + count.index}"
    revision         = var.revision
  }
}
''')
    lock='tests/terraform/route53-private/.terraform.lock.hcl' if version=='6.74.0' else 'tests/terraform/provider-compatibility/5.100.0.lock.hcl'
    shutil.copyfile(lock,work/'.terraform.lock.hcl')
    terraform=str(Path('.tools/terraform').resolve())
    variables=['-var=service_endpoints='+json.dumps(services.endpoints)]
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if args[0]!='init' else []),*args[1:]],cwd=work,text=True,capture_output=True,timeout=300)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    def output():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    first=output()
    def check(address,ttl):
        answer=query(host,port,'api.terraform.internal',tcp=True)
        assert values(answer)=={address,'192.0.2.30','192.0.2.31','192.0.2.32'} and answer.answer[0].ttl==ttl
        assert values(query(host,port,'db.terraform.example.test','SRV'))=={'1 1 5432 db-one.db.terraform.example.test.'}
    check('192.0.2.10',60)
    assert 'No changes' in run('plan','-detailed-exitcode')
    for kind in ['http','private','public']:
        resource='aws_service_discovery_'+{'http':'http_namespace','private':'private_dns_namespace','public':'public_dns_namespace'}[kind]+'.'+kind
        for resource,identifier in [(resource,first['namespaces'][kind]+(':'+first['vpc'] if kind=='private' else '')),('aws_service_discovery_service.'+kind,first['services'][kind]),('aws_service_discovery_instance.'+kind,first['services'][kind]+'/'+first['instances'][kind])]:
            subprocess.run([terraform,'state','rm',resource],cwd=work,capture_output=True,check=True)
            run('import',resource,identifier)
    for index in range(3):
        resource=f'aws_service_discovery_instance.parallel[{index}]'
        subprocess.run([terraform,'state','rm',resource],cwd=work,capture_output=True,check=True)
        run('import',resource,first['services']['private']+f'/parallel-{index}')
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=revision=two','-var=ttl=120','-var=address=192.0.2.20']
    run('apply','-auto-approve');check('192.0.2.20',120)
    second=output()
    for kind in ['private','public']:
        assert second['namespaces'][kind]==first['namespaces'][kind]
        assert second['services'][kind]==first['services'][kind]
    for sid in second['services'].values():
        arn=api.get_service(Id=sid)['Service']['Arn']
        assert {t['Key']:t['Value'] for t in api.list_tags_for_resource(ResourceARN=arn)['Tags']}=={'Environment':'local','Revision':'two'}
    for name,process in [('servicediscovery',cp),('route53',rp),('ec2',ep)]:
        process.kill();process.wait(timeout=15)
        services(name,*(['--dns-bind',f'{host}:{port}'] if name=='route53' else []))
    check('192.0.2.20',120)
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert api.list_namespaces()['Namespaces']==[] and api.list_services()['Services']==[]
    assert r53.list_hosted_zones()['HostedZones']==[]
