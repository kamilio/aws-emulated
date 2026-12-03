import json
import shutil
import subprocess
from pathlib import Path

import pytest
import requests
from test_apigateway import start
from test_sns import client
from test_discovered_logs import services


@pytest.mark.parametrize('independent',[False,True])
@pytest.mark.parametrize('provider_version',['6.74.0','5.100.0'])
def test_terraform_sqs_integration_import_update_restart_destroy(emulator,services,tmp_path,provider_version,independent):
    terraform=str(Path('.tools/terraform').resolve())
    if independent:
        processes={service:services(service)[0] for service in ['apigateway','sqs','iam','sts']}
        endpoint=services.endpoints['apigateway'];sqs=client(services.endpoints['sqs'],'sqs');iam=client(services.endpoints['iam'],'iam')
        def restart():
            for service,process in processes.items():
                process.kill();process.wait(timeout=10);services(service)
    else:
        process,endpoint,_=start(emulator);sqs=client(endpoint,'sqs');iam=client(endpoint,'iam')
        def restart():process.kill();process.wait(timeout=10);start(emulator)
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/apigateway-sqs',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    if provider_version!='6.74.0':
        config=work/'main.tf';config.write_text(config.read_text().replace('= 6.74.0','= '+provider_version));(work/'.terraform.lock.hcl').unlink()
    variables=['-var=endpoint='+endpoint]
    if independent:variables+=['-var=service_endpoints='+json.dumps(services.endpoints)]
    def run(*args,variables_enabled=True):
        result=subprocess.run([terraform,*args,'-input=false','-no-color',*(variables if variables_enabled else [])],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init',*(['-lockfile=readonly'] if provider_version=='6.74.0' else []),variables_enabled=False);run('apply','-auto-approve');first=outputs();url=first['endpoint']
    def send(value):
        response=requests.post(url,json={'value':value},timeout=10)
        assert response.status_code==202 and response.json()=={'accepted':True},response.text
    def receive(queue,value,environment):
        messages=sqs.receive_message(QueueUrl=queue,MessageAttributeNames=['All'])['Messages'];assert len(messages)==1
        assert json.loads(messages[0]['Body'])=={'value':value}
        assert messages[0]['MessageAttributes']['environment']['StringValue']==environment
        sqs.delete_message(QueueUrl=queue,ReceiptHandle=messages[0]['ReceiptHandle'])
    send('first + & = ☃');receive(first['queues']['primary'],'first + & = ☃','development')
    assert 'Messages' not in sqs.receive_message(QueueUrl=first['queues']['secondary'])
    assert 'No changes' in run('plan','-detailed-exitcode')
    prefix=first['api']+'/'+first['resource']+'/POST'
    for resource,identifier in [('aws_api_gateway_integration.send',prefix),('aws_api_gateway_integration_response.accepted',prefix+'/202')]:
        subprocess.run([terraform,'state','rm',resource],cwd=work,check=True,capture_output=True)
        imported=subprocess.run([terraform,'import','-input=false','-no-color',*variables,resource,identifier],cwd=work,text=True,capture_output=True,timeout=120)
        assert imported.returncode==0,imported.stdout+imported.stderr
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=secondary=true','-var=environment=updated'];run('apply','-auto-approve');second=outputs()
    assert first['queues']==second['queues'] and first['api']==second['api'] and first['deployment']!=second['deployment']
    send('persisted')
    restart()
    receive(second['queues']['secondary'],'persisted','updated');send('after restart');receive(second['queues']['secondary'],'after restart','updated')
    assert 'Messages' not in sqs.receive_message(QueueUrl=first['queues']['primary'])
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert client(endpoint,'apigateway').get_rest_apis()['items']==[] and not sqs.list_queues().get('QueueUrls') and iam.list_roles()['Roles']==[]
