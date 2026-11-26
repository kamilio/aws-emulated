import base64
import hashlib
import json
import os
import subprocess
import uuid

import pytest
from test_ecr import client
from test_lambda_image import create
from test_lambda_runtime import invoke, containers, client as lambda_client

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1', reason='Requires a reachable Docker daemon and cached Python 3.11 Lambda and alpine/socat images')
SOURCE = '''import os
counter=0
def handler(event, context):
 global counter
 counter+=1
 print('image-log-'+str(counter),flush=True)
 if event.get('fail'): raise ValueError('image failure')
 try:
  open('/var/task/readonly-check','w').write('bad')
  readonly=False
 except OSError: readonly=True
 open('/tmp/image-writable','w').write('ok')
 return {'build':BUILD,'counter':counter,'event':event,'version':context.function_version,'environment':os.getenv('GREETING'),'readonly':readonly,'cwd':os.getcwd()}
def alternate(event, context):
 return {'alternate':BUILD,'version':context.function_version}
'''


@pytest.fixture
def image_environment(emulator, tmp_path):
    binary = os.environ.get('AWS_MOCK_LAMBDA_IMAGE_BINARY')
    _, endpoint, database = emulator(bind='0.0.0.0',executable=binary)
    port = endpoint.rsplit(':',1)[1]
    endpoint = 'http://127.0.0.1:'+port
    ecr = client(endpoint)
    api = lambda_client(endpoint)
    name = 'lambda-'+uuid.uuid4().hex[:12]
    uri = ecr.create_repository(repositoryName=name)['repository']['repositoryUri']
    tags = set()
    helper = None
    config = tmp_path/'docker-config'; config.mkdir()
    env = {**os.environ,'DOCKER_CONFIG':str(config),'DOCKER_BUILDKIT':'0'}
    def docker(*args, input=None, check=True):
        result = subprocess.run(['docker',*args],input=input,text=True,capture_output=True,env=env,timeout=180)
        if check: assert result.returncode==0,result.stdout+result.stderr
        return result
    build = tmp_path/'build'; build.mkdir()
    (build/'Dockerfile').write_text('FROM public.ecr.aws/lambda/python:3.11\nCOPY app.py /var/task/app.py\nCMD ["app.handler"]\n')
    def push(number, tag='latest'):
        (build/'app.py').write_text('BUILD='+str(number)+'\n'+SOURCE)
        full = uri+':'+tag; tags.add(full)
        docker('build','--pull=false','--label','aws-emulated.test.lambda-image='+name,'-t',full,str(build))
        docker('push',full)
        return ecr.describe_images(repositoryName=name,imageIds=[{'imageTag':tag}])['imageDetails'][0]['imageDigest']
    try:
        host = os.environ.get('AWS_MOCK_TEST_ECR_HOST','10.0.2.2')
        helper = docker('run','-d','--network','host','--label','aws-emulated.test.lambda-image='+name,'alpine/socat:1.8.0.3',f'TCP-LISTEN:{port},fork,reuseaddr',f'TCP:{host}:{port}').stdout.strip()
        token = ecr.get_authorization_token()['authorizationData'][0]['authorizationToken']
        docker('login','127.0.0.1:'+port,'--username','AWS','--password-stdin',input=base64.b64decode(token).decode().split(':',1)[1])
        yield api,ecr,uri,name,push,docker,database,endpoint
    finally:
        emulator.stop()
        ids = containers(database)
        if ids: docker('rm','-f',*ids)
        if helper: docker('rm','-f',helper)
        if tags: docker('image','rm','-f',*tags,check=False)
        owner = hashlib.sha256(str(database.resolve()).encode()).hexdigest()
        owned = docker('image','ls','--format','{{.Repository}}:{{.Tag}}','--filter','reference=aws-emulated-lambda-'+owner+':*').stdout.split()
        if owned: docker('image','rm',*owned)
        images = docker('image','ls','-q','--filter','label=aws-emulated.test.lambda-image='+name).stdout.split()
        if images: docker('image','rm','-f',*sorted(set(images)))


def test_real_image_runtime_digest_pin_versions_overrides_restart_and_cleanup(image_environment, emulator):
    api,ecr,uri,repo,push,docker,database,endpoint = image_environment
    first = push(1)
    config = create(api,uri+':latest',Publish=True,MemorySize=256,Timeout=5,Environment={'Variables':{'GREETING':'from-lambda'}})
    response, value = invoke(api,'image',{'message':'hello'},LogType='Tail')
    assert 'FunctionError' not in response,value
    assert value=={'build':1,'counter':1,'event':{'message':'hello'},'version':'$LATEST','environment':'from-lambda','readonly':True,'cwd':'/var/task'}
    assert 'image-log-1' in base64.b64decode(response['LogResult']).decode()
    assert invoke(api,'image')[1]['counter']==2
    response,value = invoke(api,'image',{'fail':True})
    assert response['FunctionError']=='Unhandled' and value['errorMessage']=='image failure'
    second = push(2)
    assert first != second
    assert api.get_function(FunctionName='image')['Code']['ResolvedImageUri']==uri+'@'+first
    api.update_function_configuration(FunctionName='image',ImageConfig={'Command':['app.alternate']})
    assert invoke(api,'image')[1]=={'alternate':1,'version':'$LATEST'}
    assert invoke(api,'image',Qualifier='1')[1]['build']==1
    api.update_function_code(FunctionName='image',ImageUri=uri+':latest',Publish=True)
    assert invoke(api,'image')[1]=={'alternate':2,'version':'$LATEST'}
    api.create_alias(FunctionName='image',Name='live',FunctionVersion='2')
    assert invoke(api,'image',Qualifier='live')[1]=={'alternate':2,'version':'2'}
    api.update_function_configuration(FunctionName='image',ImageConfig={'EntryPoint':['/var/lang/bin/python3','-m','awslambdaric'],'Command':['app.handler'],'WorkingDirectory':'/var/task'})
    assert invoke(api,'image')[1]['build']==2
    emulator.stop()
    assert containers(database)==[]
    owner = hashlib.sha256(str(database.resolve()).encode()).hexdigest()
    assert docker('image','ls','--format','{{.Repository}}:{{.Tag}}','--filter','reference=aws-emulated-lambda-'+owner+':*').stdout.strip()==''
    if os.environ.get('AWS_MOCK_LAMBDA_NO_ECR_BINARY'):
        from botocore.exceptions import ClientError
        emulator(executable=os.environ['AWS_MOCK_LAMBDA_NO_ECR_BINARY'])
        assert api.get_function(FunctionName='image',Qualifier='1')['Code']['ResolvedImageUri']==uri+'@'+first
        with pytest.raises(ClientError): create(api,uri+':latest',name='disabled-ecr')
        with pytest.raises(ClientError): invoke(api,'image')
        emulator.stop()
    emulator(executable=os.environ.get('AWS_MOCK_LAMBDA_IMAGE_BINARY'))
    assert invoke(api,'image',Qualifier='1')[1]['build']==1
    assert invoke(api,'image',Qualifier='live')[1]['alternate']==2
    ecr.delete_repository(repositoryName=repo,force=True)
    from botocore.exceptions import ClientError
    with pytest.raises(ClientError): invoke(api,'image')
    api.delete_function(FunctionName='image')
    assert containers(database)==[]
