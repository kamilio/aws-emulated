import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_elbv2 import client, free_port
from test_elbv2_lambda import start, send
from test_lambda_runtime import deployment
from test_sns import client as aws
from test_autoscaling import wait_for

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA')!='1',reason='Requires native Lambda runtime')
SOURCE='''import os,json
def handler(event,context):
 if event['path']=='/health': return {'statusCode':200}
 if event['path']=='/fail': raise ValueError('application failure')
 multi='multiValueHeaders' in event
 return {'statusCode':200,'isBase64Encoded':False,'multiValueHeaders' if multi else 'headers':{'Content-Type':['application/json']} if multi else {'Content-Type':'application/json'},'body':json.dumps({'event':event,'environment':os.environ['ENVIRONMENT'],'version':context.function_version})}
'''


@pytest.mark.parametrize('provider_version',['6.74.0','5.100.0'])
def test_terraform_lambda_alb_import_alias_health_update_restart_destroy(emulator,tmp_path,provider_version):
    terraform=str(Path('.tools/terraform').resolve());process,endpoint,_=start(emulator);api=client(endpoint)
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/elbv2-lambda',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    (work/'function.zip').write_bytes(deployment(SOURCE))
    if provider_version!='6.74.0':
        config=work/'main.tf';config.write_text(config.read_text().replace('= 6.74.0','= '+provider_version));(work/'.terraform.lock.hcl').unlink()
    variables=['-var=endpoint='+endpoint,'-var=listener_port='+str(free_port())]
    def run(*args,variables_enabled=True):
        result=subprocess.run([terraform,*args,'-input=false','-no-color',*(variables if variables_enabled else [])],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init',*(['-lockfile=readonly'] if provider_version=='6.74.0' else []),variables_enabled=False);run('apply','-auto-approve');first=outputs();url=first['endpoint']
    def call(environment,version,multi):
        status,headers,body=send(url,'/echo?key=one&key=two&encoded=a%2Bb+c',headers=[('Content-Type','application/json'),('X-Duplicate','one'),('X-Duplicate','two')],body=b'{"message":"hello"}')
        value=json.loads(body);assert status==200,value
        assert value['environment']==environment and value['version']==version
        event=value['event'];assert event['body']=='{"message":"hello"}' and not event['isBase64Encoded']
        if multi:assert event['multiValueHeaders']['x-duplicate']==['one','two'] and event['multiValueQueryStringParameters']['key']==['one','two']
        else:assert event['headers']['x-duplicate']=='two' and event['queryStringParameters']['key']=='two'
        assert send(url,'/fail')[0]==502
    call('development',first['version'],False);assert 'No changes' in run('plan','-detailed-exitcode')
    for resource,key in [('aws_lb.app','balancer'),('aws_lb_target_group.app','group'),('aws_lb_listener.app','listener')]:
        subprocess.run([terraform,'state','rm',resource],cwd=work,check=True,capture_output=True)
        imported=subprocess.run([terraform,'import','-input=false','-no-color',*variables,resource,first[key]],cwd=work,text=True,capture_output=True,timeout=120)
        assert imported.returncode==0,imported.stdout+imported.stderr
    # The provider restores three schema defaults after import even for Lambda
    # groups. Its target-type filter never sends these network attributes to AWS.
    planned=subprocess.run([terraform,'plan','-input=false','-no-color','-detailed-exitcode','-out=import.plan',*variables],cwd=work,text=True,capture_output=True,timeout=120)
    assert planned.returncode==2,planned.stdout+planned.stderr
    plan=json.loads(subprocess.check_output([terraform,'show','-json','import.plan'],cwd=work))
    changes=[r for r in plan['resource_changes'] if r['change']['actions']!=['no-op']]
    assert len(changes)==1 and changes[0]['address']=='aws_lb_target_group.app' and changes[0]['change']['actions']==['update']
    before=changes[0]['change']['before'];after=changes[0]['change']['after']
    assert {key for key in after if before.get(key)!=after[key]}=={'deregistration_delay','proxy_protocol_v2','slow_start'}
    run('apply','-auto-approve');assert outputs()==first
    assert api.describe_target_group_attributes(TargetGroupArn=first['group'])['Attributes']==[{'Key':'lambda.multi_value_headers.enabled','Value':'false'}]
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=environment=updated','-var=multi_value=true','-var=health_enabled=true'];run('apply','-auto-approve');second=outputs()
    for key in ['alias','group','balancer','listener','endpoint']:assert first[key]==second[key]
    assert first['version']!=second['version'];call('updated',second['version'],True)
    health=lambda:api.describe_target_health(TargetGroupArn=first['group'])['TargetHealthDescriptions'][0]['TargetHealth']['State']
    wait_for(health,lambda value:value=='healthy')
    process.kill();process.wait(timeout=10);start(emulator);call('updated',second['version'],True)
    wait_for(health,lambda value:value=='healthy')
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables[-1]='-var=health_enabled=false';variables[-2]='-var=multi_value=false';run('apply','-auto-approve');call('updated',second['version'],False)
    assert health()=='unavailable' and 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert api.describe_load_balancers()['LoadBalancers']==[] and api.describe_target_groups()['TargetGroups']==[] and aws(endpoint,'lambda').list_functions()['Functions']==[]
