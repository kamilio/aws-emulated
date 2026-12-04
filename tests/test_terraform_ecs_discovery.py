import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
import requests
from test_ecs import client
from test_ecs_runtime import runtime,docker,empty
from test_ecs_native import native, until
from test_ecs_native_network import podman
from test_ecs_services import settled
from test_servicediscovery import client as discovery
from test_ecs_discovery import dns_address,enable_dns
from test_route53_dns import query,values
from test_discovered_logs import services
from test_service_discovery import publish

@pytest.mark.parametrize('version,independent,native_mode', [('6.70.0',False,False),('6.74.0',False,False),('5.100.0',True,False),('6.74.0',True,False),('5.100.0','services',False),('6.74.0','services',False),pytest.param('5.100.0','services',True,id='native-5.100.0'),pytest.param('6.74.0','services',True,id='native-6.74.0')])
def test_terraform_ecs_cloud_map_registers_native_tasks_import_update_restart_destroy(request,emulator,services,tmp_path,monkeypatch,version,independent,native_mode):
    flag = 'AWS_MOCK_TEST_ECS_NATIVE' if native_mode else 'AWS_MOCK_TEST_ECS'
    if os.environ.get(flag) != '1': pytest.skip('Requires the selected ECS runtime')
    if native_mode:
        process,endpoint,_,root,start = request.getfixturevalue('native')
        execute = lambda *args: podman(root,*args)
    else:
        process,endpoint,_,owner = request.getfixturevalue('runtime')
        execute = docker
    temporary=tmp_path.parent/'tf-tmp';temporary.mkdir(exist_ok=True);monkeypatch.setenv('TMPDIR',str(temporary))
    selected=os.environ.get('AWS_MOCK_ECS_BINARY')
    process.terminate();process.wait(timeout=15)
    dns_endpoint=endpoint
    peers={}
    if independent:
        if not selected:pytest.skip('Set AWS_MOCK_ECS_BINARY for the selected service layout')
        rp,dns_endpoint,_=services('route53','--dns-bind','127.0.0.1:0')
        if independent=='services':
            peers={name:services(name) for name in ['ec2','servicediscovery','apigatewayv2','sts'] + ([] if native_mode else ['logs'])}
            services.endpoints['ecs']=endpoint
        else:
            services.endpoints.update(ec2=endpoint,ecs=endpoint,servicediscovery=endpoint,apigatewayv2=endpoint,sts=endpoint)
        publish(tmp_path,services.endpoints)
        if native_mode:
            process,_=start(True,'--dns-bind','127.0.0.1:0')
        else:
            args=('--endpoint',endpoint.replace('127.0.0.1',os.environ['AWS_MOCK_TEST_ECS_HOST']),'--dns-bind','127.0.0.1:0','--service-endpoints',str(tmp_path/'endpoints.json'))
            process,_,_=emulator(*args,executable=selected)
    else:
        process,_,_=enable_dns(emulator,endpoint)
    api,cloud=client(endpoint),discovery(services.endpoints["servicediscovery"] if independent=="services" else endpoint)
    terraform=str(Path('.tools/terraform').resolve());work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/ecs-discovery',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    if version != '6.70.0':
        main=work/'main.tf';main.write_text(main.read_text().replace('= 6.70.0','= '+version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    if native_mode:
        main=work/'main.tf';main.write_text(main.read_text().replace('= "2m"','= "15m"'))
    variables=['-var=endpoint='+endpoint]
    if independent:variables+=['-var=service_endpoints='+json.dumps(services.endpoints)]
    def run(*args,variables=variables):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*variables,*args[1:]],cwd=work,text=True,capture_output=True,timeout=1000 if native_mode else 180)
        assert result.returncode==0,(result.stdout+result.stderr)[-8000:]
        return result.stdout+result.stderr
    def output():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    def tasks():
        ids=api.list_tasks(cluster='local-discovery',serviceName='app')['taskArns']
        return api.describe_tasks(cluster='local-discovery',tasks=ids)['tasks'] if ids else []
    def check(count,port):
        deployed=tasks();instances=cloud.discover_instances(NamespaceName='terraform.internal',ServiceName='app')['Instances']
        assert len(deployed)==len(instances)==count
        if count==2:assert {t['availabilityZone'] for t in deployed}=={'us-east-1a','us-east-1b'}
        assert {v['InstanceId'] for v in instances}=={t['taskArn'].rsplit('/',1)[1] for t in deployed}
        host,dns_port=dns_address(dns_endpoint)
        assert values(query(host,dns_port,'app.terraform.internal','SRV'))=={f'1 1 {port} '+v['InstanceId']+'.app.terraform.internal.' for v in instances}
        # Each discovered address reaches the real application's listener.
        for value in instances:
            address=value['Attributes']['AWS_INSTANCE_IPV4'];assert value['Attributes']['AWS_INSTANCE_PORT']==str(port)
            result=execute('exec',deployed[0]['containers'][0]['runtimeId'],'python3','-c',f"import urllib.request;print(urllib.request.urlopen('http://{address}:{port}').status)")
            assert result.strip()=='200'
            target=value['InstanceId']+'.app.terraform.internal'
            result=execute('exec',deployed[0]['containers'][0]['runtimeId'],'python3','-c',f"import urllib.request;print(urllib.request.urlopen('http://{target}:{port}',timeout=5).status)")
            assert result.strip()=='200'
        gateway=output()['gateway']
        if not native_mode: gateway=gateway.replace(os.environ['AWS_MOCK_TEST_ECS_HOST'],'127.0.0.1')
        response=requests.get(gateway,timeout=30)
        assert response.status_code==200 and 'Directory listing' in response.text,response.text
        return {v['taskArn']:v['containers'][0]['runtimeId'] for v in deployed}
    run('init','-lockfile=readonly',variables=[]);run('apply','-auto-approve');settled(api,'app',cluster='local-discovery');first=output();check(1,8080)
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=environment=staging','-var=desired_count=2','-var=port=9090']
    run('apply','-auto-approve');assert output()==first;native=check(2,9090)
    assert 'No changes' in run('plan','-detailed-exitcode')
    imports=[('aws_ecs_service.app','local-discovery/app'),('aws_apigatewayv2_vpc_link.app',first['vpc_link']),('aws_apigatewayv2_integration.app',first['api_id']+'/'+first['integration'])]
    if independent=='services':
        namespace_id=cloud.get_service(Id=first['registry'])['Service']['NamespaceId']
        imports += [('aws_service_discovery_private_dns_namespace.app',namespace_id+':'+first['vpc']),('aws_service_discovery_service.app',first['registry'])]
        from test_discovered_logs import events
        from test_sns import client as aws_client
        logs=aws_client(services.endpoints['logs'],'logs')
        until(lambda:all(any(arn.rsplit('/',1)[1] in e['logStreamName'] for e in events(logs,'/aws/ecs/local-discovery')) for arn in native))
    for resource,ident in imports:
        subprocess.run([terraform,'state','rm',resource],cwd=work,capture_output=True,check=True)
        run('import',resource,ident)
    run('apply','-auto-approve')
    assert check(2,9090)==native
    process.kill();process.wait(timeout=15)
    if native_mode: start(True,'--dns-bind','127.0.0.1:0')
    else: emulator(executable=selected)
    settled(api,'app',cluster='local-discovery')
    if independent:
        rp.kill();rp.wait(timeout=15);services('route53','--dns-bind','127.0.0.1:0')
        for name,(peer,_,_) in peers.items():peer.kill();peer.wait(timeout=15);services(name)
    assert check(2,9090)==native and 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    if native_mode:
        from test_ecs_native import client as native_client
        ec2=native_client(services.endpoints['ec2'],'ec2')
        until(lambda: not ec2.describe_network_interfaces()['NetworkInterfaces'])
        until(lambda: (root/'stopping').exists())
    else: empty(owner)
    assert api.list_clusters()['clusterArns']==[] and cloud.list_namespaces()['Namespaces']==[] and cloud.list_services()['Services']==[]
