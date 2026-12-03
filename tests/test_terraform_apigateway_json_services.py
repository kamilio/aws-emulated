import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
import requests
from test_apigateway import start
from test_sns import client
from test_stepfunctions import finished
from test_discovered_logs import services
from test_service_discovery import publish


@pytest.mark.parametrize('independent_gateway',[False,True])
@pytest.mark.parametrize('provider_version',['6.74.0','5.100.0'])
def test_terraform_json_services_import_versions_restart_destroy(emulator,services,tmp_path,provider_version,independent_gateway):
    terraform=str(Path('.tools/terraform').resolve())
    if independent_gateway:
        # This fixture retains its real workflow-to-DynamoDB task, whose owner is
        # still a combined service. The REST gateway owns neither backend.
        backend=os.environ.get('AWS_MOCK_GATEWAY_WORKFLOWS_BINARY')
        if not backend:pytest.skip('Set AWS_MOCK_GATEWAY_WORKFLOWS_BINARY')
        process,backend_endpoint,_=emulator(executable=backend)
        processes={service:services(service)[0] for service in ['apigateway','iam','sts']}
        endpoint=services.endpoints['apigateway'];services.endpoints.update(dynamodb=backend_endpoint,states=backend_endpoint)
        publish(tmp_path,services.endpoints)
        def restart():
            process.kill();process.wait(timeout=10);emulator(executable=backend)
            for service,child in processes.items():
                child.kill();child.wait(timeout=10);services(service)
    else:
        process,endpoint,_=start(emulator);backend_endpoint=endpoint
        def restart():process.kill();process.wait(timeout=10);start(emulator)
    db=client(backend_endpoint,'dynamodb');states=client(backend_endpoint,'stepfunctions')
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/apigateway-json-services',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    if provider_version!='6.74.0':
        config=work/'main.tf';config.write_text(config.read_text().replace('= 6.74.0','= '+provider_version));(work/'.terraform.lock.hcl').unlink()
    variables=['-var=endpoint='+endpoint]
    if independent_gateway:variables+=['-var=service_endpoints='+json.dumps(services.endpoints)]
    def run(*args,variables_enabled=True):
        result=subprocess.run([terraform,*args,'-input=false','-no-color',*(variables if variables_enabled else [])],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init',*(['-lockfile=readonly'] if provider_version=='6.74.0' else []),variables_enabled=False);run('apply','-auto-approve');first=outputs();url=first['endpoint']
    def send(route,key):
        response=requests.post(url+'/'+route,json={'id':key,'value':"it's quoted \" + & ☃"},timeout=10)
        assert response.status_code==200,response.text
        return response.json()
    def stored(key,environment):
        item=db.get_item(TableName=first['table'],Key={'id':{'S':key}})['Item']
        assert item['value']['S']=="it's quoted \" + & ☃" and item['environment']['S']==environment
    assert send('items','direct-one')=={};stored('direct-one','development')
    execution=send('workflows','flow-one')['executionArn'];assert finished(states,execution)['status']=='SUCCEEDED';stored('flow-one','development')
    assert 'No changes' in run('plan','-detailed-exitcode')
    for key in ['items','workflows']:
        prefix=first['api']+'/'+first['resources'][key]+'/POST'
        for resource,identifier in [(f'aws_api_gateway_integration.service["{key}"]',prefix),(f'aws_api_gateway_integration_response.success["{key}"]',prefix+'/200')]:
            subprocess.run([terraform,'state','rm',resource],cwd=work,check=True,capture_output=True)
            imported=subprocess.run([terraform,'import','-input=false','-no-color',*variables,resource,identifier],cwd=work,text=True,capture_output=True,timeout=120)
            assert imported.returncode==0,imported.stdout+imported.stderr
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=environment=updated'];run('apply','-auto-approve');second=outputs()
    assert first['alias']==second['alias'] and first['resources']==second['resources'] and first['deployment']!=second['deployment']
    send('items','direct-two');stored('direct-two','updated')
    execution=send('workflows','flow-two')['executionArn']
    restart()
    assert finished(states,execution)['status']=='SUCCEEDED';stored('flow-two','updated');stored('direct-one','development')
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert client(endpoint,'apigateway').get_rest_apis()['items']==[] and db.list_tables()['TableNames']==[] and states.list_state_machines()['stateMachines']==[]
