import json
import shutil
import subprocess
from pathlib import Path

from test_servicediscovery import client, start
from test_route53_dns import query, values


def test_terraform_cloud_map_import_update_restart_dns_destroy(emulator,tmp_path):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    process,endpoint,_,host,port=start(emulator);api=client(endpoint)
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/servicediscovery',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    variables=['-var=endpoint='+endpoint]
    def run(*args,variables=variables):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*variables,*args[1:]],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def output():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly',variables=[]);run('apply','-auto-approve')
    original=output()
    assert values(query(host,port,'api.terraform.internal'))=={'192.0.2.10'}
    assert values(query(host,port,'db.terraform.example.test','SRV'))=={'1 1 5432 db-one.db.terraform.example.test.'}
    assert api.discover_instances(NamespaceName='terraform-http',ServiceName='worker')['Instances'][0]['Attributes']=={'stage':'one'}
    assert 'No changes' in run('plan','-detailed-exitcode')
    for kind in ['http','private','public']:
        resource='aws_service_discovery_'+{'http':'http_namespace','private':'private_dns_namespace','public':'public_dns_namespace'}[kind]+'.'+kind
        for resource,id in [(resource,original['namespaces'][kind]+(':'+original['vpc'] if kind=='private' else '')),('aws_service_discovery_service.'+kind,original['services'][kind]),('aws_service_discovery_instance.'+kind,original['services'][kind]+'/'+original['instances'][kind])]:
            subprocess.run([terraform,'state','rm',resource],cwd=work,capture_output=True,check=True)
            run('import',resource,id)
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=revision=two','-var=ttl=120','-var=address=192.0.2.20']
    run('apply','-auto-approve');updated=output()
    # Provider 6.70 replaces HTTP namespaces when their description changes.
    assert updated['namespaces']['http']!=original['namespaces']['http']
    for kind in ['private','public']:
        assert updated['namespaces'][kind]==original['namespaces'][kind]
        assert updated['services'][kind]==original['services'][kind]
    original=updated
    assert values(query(host,port,'api.terraform.internal'))=={'192.0.2.20'}
    assert query(host,port,'api.terraform.internal').answer[0].ttl==120
    assert api.discover_instances(NamespaceName='terraform-http',ServiceName='worker')['Instances'][0]['Attributes']=={'stage':'two'}
    for id in original['services'].values():
        assert {v['Key']:v['Value'] for v in api.list_tags_for_resource(ResourceARN=api.get_service(Id=id)['Service']['Arn'])['Tags']}=={'Environment':'local','Revision':'two'}
    process.kill();process.wait(timeout=15);_,_,_,host,port=start(emulator)
    assert values(query(host,port,'api.terraform.internal'))=={'192.0.2.20'}
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert api.list_namespaces()['Namespaces']==[] and api.list_services()['Services']==[]
