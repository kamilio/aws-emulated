"""Lambda versions retain independently owned ECR images through code changes."""
import json
import os
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest
from botocore.exceptions import ClientError

from test_autoscaling_discovered_tracking import cw_delay
from test_discovered_logs import services
from test_ecr import client, INDEX
from test_lambda_image import create, push
from test_scheduler import records, execute
from test_service_discovery import publish


@pytest.fixture
def independent_image_code(services,emulator,tmp_path):
    ep,ee,ed=services('ecr')
    binary=os.environ.get('AWS_MOCK_LAMBDA_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_LAMBDA_BINARY to standalone Lambda')
    process,endpoint,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=binary)
    services.endpoints['lambda']=endpoint;publish(tmp_path,services.endpoints)
    api=client(endpoint,service='lambda');ecr=client(ee)
    uri=ecr.create_repository(repositoryName='images')['repository']['repositoryUri']
    s=SimpleNamespace(root=tmp_path,process=process,endpoint=endpoint,database=database,api=api,ecr=ecr,ecr_process=ep,ecr_endpoint=ee,ecr_database=ed,uri=uri)
    def restart(executable=None,discovery=True):
        if s.process.poll() is None:s.process.terminate();s.process.wait(timeout=20)
        args=['--service-endpoints',str(tmp_path/'endpoints.json')] if discovery else ['--endpoint',endpoint]
        s.process,_,_=emulator(*args,executable=executable or binary)
    s.restart=restart
    return s


def test_remote_image_versions_and_saved_owner_survive_module_changes(independent_image_code):
    s=independent_image_code;first,_=push(s.ecr,'images')
    original=create(s.api,s.uri+':latest',Publish=True)
    assert original['Version']=='1'
    second,_=push(s.ecr,'images',version=2)
    assert s.api.get_function(FunctionName='image')['Code']['ResolvedImageUri']==s.uri+'@'+first
    s.api.update_function_code(FunctionName='image',ImageUri=s.uri+':latest',Publish=True)
    assert s.api.get_function(FunctionName='image')['Code']['ResolvedImageUri']==s.uri+'@'+second
    assert s.api.get_function(FunctionName='image',Qualifier='1')['Code']['ResolvedImageUri']==s.uri+'@'+first
    assert not records(s.database,"SELECT name FROM sqlite_master WHERE name LIKE 'ecr_%'")
    full=os.environ.get('AWS_MOCK_LAMBDA_ECR_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_LAMBDA_ECR_FULL_BINARY')
    s.restart(executable=full)
    assert not records(s.database,'SELECT id FROM ecr_repositories')
    s.api.update_function_code(FunctionName='image',ImageUri=s.uri+'@'+first)
    assert all(json.loads(code)['Owner']=='ecr' for code, in records(s.database,'SELECT code FROM lambda_functions'))
    s.restart(discovery=False)
    with pytest.raises(ClientError):s.api.update_function_code(FunctionName='image',ImageUri=s.uri+':latest')
    assert s.api.get_function(FunctionName='image')['Code']['ResolvedImageUri']==s.uri+'@'+first
    s.restart();s.api.update_function_code(FunctionName='image',ImageUri=s.uri+':latest')
    assert s.api.get_function(FunctionName='image')['Code']['ResolvedImageUri']==s.uri+'@'+second


def test_remote_validation_and_owner_outage_preserve_code(independent_image_code,services):
    s=independent_image_code;digest,text=push(s.ecr,'images');original=create(s.api,s.uri+':latest')
    push(s.ecr,'images',tag='arm',architecture='arm64')
    push(s.ecr,'images',tag='volumes',config={'Entrypoint':['/entrypoint'],'Volumes':{'/data':{}}})
    index=json.dumps({'schemaVersion':2,'mediaType':INDEX,'manifests':[{'digest':digest,'size':len(text),'mediaType':'application/vnd.oci.image.manifest.v1+json','platform':{'os':'linux','architecture':'amd64'}}]})
    s.ecr.put_image(repositoryName='images',imageManifest=index,imageTag='index')
    for uri in [s.uri+':missing',s.uri+':arm',s.uri+':volumes',s.uri+':index',s.uri.replace('/000000000000/','/111111111111/')+':latest',s.uri.replace('/us-east-1/','/eu-west-1/')+':latest']:
        with pytest.raises(ClientError) as error:s.api.update_function_code(FunctionName='image',ImageUri=uri)
        assert error.value.response['Error']['Code']=='InvalidParameterValueException'
    s.ecr_process.kill();s.ecr_process.wait(timeout=10)
    with pytest.raises(ClientError):s.api.update_function_code(FunctionName='image',ImageUri=s.uri+':latest')
    with pytest.raises(ClientError):create(s.api,s.uri+':latest',name='unavailable')
    assert s.api.get_function_configuration(FunctionName='image')['RevisionId']==original['RevisionId']
    assert len(s.api.list_functions()['Functions'])==1
    s.ecr_process,_,_=services('ecr')
    s.api.update_function_code(FunctionName='image',ImageUri=s.uri+':latest')


@pytest.mark.parametrize('concurrent',['configuration','recreate','tags','checkpoint'])
def test_remote_resolution_rechecks_revision_and_preserves_concurrent_changes(independent_image_code,services,concurrent):
    s=independent_image_code;first,_=push(s.ecr,'images');original=create(s.api,s.uri+':latest')
    second,_=push(s.ecr,'images',version=2)
    with cw_delay(s,services,'ResolveImage',service='ecr',first_only=True) as (entered,resume,_):
        with ThreadPoolExecutor() as pool:
            future=pool.submit(s.api.update_function_code,FunctionName='image',ImageUri=s.uri+':latest',Publish=True)
            assert entered.wait(10)
            if concurrent=='configuration':s.api.update_function_configuration(FunctionName='image',Description='concurrent')
            elif concurrent=='recreate':
                s.api.delete_function(FunctionName='image');create(s.api,s.uri+'@'+first)
            elif concurrent=='tags':s.api.tag_resource(Resource=original['FunctionArn'],Tags={'concurrent':'kept'})
            else:execute(s.database,"CREATE TRIGGER fail_code BEFORE UPDATE ON lambda_functions BEGIN SELECT RAISE(ABORT,'image checkpoint failed'); END")
            resume.set()
            if concurrent in ['configuration','recreate','checkpoint']:
                with pytest.raises(ClientError) as error:future.result(timeout=15)
                if concurrent!='checkpoint':assert error.value.response['Error']['Code']=='PreconditionFailedException'
            else:assert future.result(timeout=15)['Version']=='1'
    current=s.api.get_function(FunctionName='image')
    if concurrent=='tags':
        assert current['Tags']=={'concurrent':'kept'} and current['Code']['ResolvedImageUri']==s.uri+'@'+second
    else:
        assert current['Code']['ResolvedImageUri']==s.uri+'@'+first
        assert len(s.api.list_versions_by_function(FunctionName='image')['Versions'])==1
        if concurrent=='configuration':assert current['Configuration']['Description']=='concurrent'
        if concurrent=='checkpoint':execute(s.database,'DROP TRIGGER fail_code')


@pytest.fixture
def native_images(independent_image_code,services,tmp_path):
    import base64
    import hashlib
    import subprocess
    import uuid
    from test_lambda_image_runtime import SOURCE
    from test_lambda_runtime import containers
    if os.environ.get('AWS_MOCK_TEST_LAMBDA')!='1':pytest.skip('Requires Docker and cached Python 3.11 Lambda image')
    s=independent_image_code;_,le,_=services('logs');s.logs=client(le,service='logs')
    s.owner=hashlib.sha256(str(s.database.resolve()).encode()).hexdigest();label=uuid.uuid4().hex
    config=tmp_path/'docker-config';config.mkdir();env={**os.environ,'DOCKER_CONFIG':str(config),'DOCKER_BUILDKIT':'0'}
    def docker(*args,input=None,check=True):
        result=subprocess.run(['docker',*args],input=input,text=True,capture_output=True,env=env,timeout=180)
        if check:assert result.returncode==0,result.stdout+result.stderr
        return result
    s.docker=docker;tags=set();helper=None
    build=tmp_path/'build';build.mkdir();(build/'Dockerfile').write_text('FROM public.ecr.aws/lambda/python:3.11\nCOPY app.py /var/task/app.py\nCMD ["app.handler"]\n')
    def push_image(version,tag='latest'):
        (build/'app.py').write_text('BUILD='+str(version)+'\n'+SOURCE)
        target=s.uri+':'+tag;tags.add(target)
        docker('build','--pull=false','--label','aws-emulated.test.lambda-image='+label,'-t',target,str(build));docker('push',target)
        return s.ecr.describe_images(repositoryName='images',imageIds=[{'imageTag':tag}])['imageDetails'][0]['imageDigest']
    s.push=push_image
    try:
        port=s.ecr_endpoint.rsplit(':',1)[1]
        helper=docker('run','-d','--network','host','alpine/socat:1.8.0.3',f'TCP-LISTEN:{port},fork,reuseaddr',f'TCP:{os.environ.get("AWS_MOCK_TEST_ECR_HOST","10.0.2.2")}:{port}').stdout.strip()
        token=s.ecr.get_authorization_token()['authorizationData'][0]['authorizationToken']
        docker('login','127.0.0.1:'+port,'--username','AWS','--password-stdin',input=base64.b64decode(token).decode().split(':',1)[1])
        yield s
    finally:
        if s.process.poll() is None:s.process.terminate();s.process.wait(timeout=30)
        ids=containers(s.database)
        if ids:docker('rm','-f',*ids)
        if helper:docker('rm','-f',helper)
        owned=docker('image','ls','--format','{{.Repository}}:{{.Tag}}','--filter','reference=aws-emulated-lambda-'+s.owner+':*').stdout.split()
        if owned:docker('image','rm',*owned)
        if tags:docker('image','rm','-f',*tags,check=False)
        images=docker('image','ls','-q','--filter','label=aws-emulated.test.lambda-image='+label).stdout.split()
        if images:docker('image','rm','-f',*sorted(set(images)))


def test_native_images_pin_versions_logs_outages_restarts_and_cleanup(native_images,services):
    import base64
    from test_lambda_runtime import invoke, containers
    from test_discovered_logs import until, events
    s=native_images;first=s.push(1)
    create(s.api,s.uri+':latest',Publish=True,MemorySize=256,Timeout=10)
    response,value=invoke(s.api,'image',LogType='Tail')
    assert 'FunctionError' not in response,value
    assert value['build']==1 and value['readonly'] and value['counter']==1
    assert 'image-log-1' in base64.b64decode(response['LogResult']).decode()
    second=s.push(2)
    assert invoke(s.api,'image')[1]['build']==1
    s.api.update_function_code(FunctionName='image',ImageUri=s.uri+':latest',Publish=True)
    s.api.create_alias(FunctionName='image',Name='live',FunctionVersion='2')
    assert invoke(s.api,'image',Qualifier='live')[1]['build']==2
    assert invoke(s.api,'image',Qualifier='1')[1]['build']==1
    until(lambda:any('image-log-' in e['message'] for e in events(s.logs,'/aws/lambda/image')))
    s.restart()
    assert invoke(s.api,'image',Qualifier='1')[1]['build']==1
    s.ecr_process.kill();s.ecr_process.wait(timeout=10)
    assert invoke(s.api,'image',Qualifier='1')[1]['build']==1
    with pytest.raises(ClientError):invoke(s.api,'image',Qualifier='live')
    s.ecr_process,_,_=services('ecr')
    assert invoke(s.api,'image',Qualifier='live')[1]['build']==2
    s.restart(executable=os.environ['AWS_MOCK_LAMBDA_ECR_FULL_BINARY'])
    assert invoke(s.api,'image',Qualifier='live')[1]['build']==2
    assert not records(s.database,'SELECT id FROM ecr_repositories')
    s.api.delete_function(FunctionName='image')
    assert containers(s.database)==[]
    s.process.terminate();s.process.wait(timeout=30)
    assert not s.docker('image','ls','--format','{{.Repository}}:{{.Tag}}','--filter','reference=aws-emulated-lambda-'+s.owner+':*').stdout.strip()


def test_concurrent_create_cannot_overwrite_function_or_publish_partial_version(independent_image_code,services):
    s=independent_image_code;first,_=push(s.ecr,'images');second,_=push(s.ecr,'images',version=2,tag='next')
    with cw_delay(s,services,'ResolveImage',service='ecr',first_only=True) as (entered,resume,_):
        with ThreadPoolExecutor() as pool:
            future=pool.submit(create,s.api,s.uri+':latest',Publish=True)
            assert entered.wait(10)
            create(s.api,s.uri+':next',Tags={'winner':'kept'});resume.set()
            with pytest.raises(ClientError) as error:future.result(timeout=15)
            assert error.value.response['Error']['Code']=='ResourceConflictException'
    current=s.api.get_function(FunctionName='image')
    assert current['Code']['ResolvedImageUri']==s.uri+'@'+second and current['Tags']=={'winner':'kept'}
    assert len(s.api.list_versions_by_function(FunctionName='image')['Versions'])==1
    execute(s.database,"CREATE TRIGGER fail_creation BEFORE INSERT ON lambda_functions WHEN new.name='failed' BEGIN SELECT RAISE(ABORT,'failed image create'); END")
    with pytest.raises(ClientError):create(s.api,s.uri+':latest',name='failed',Publish=True)
    assert not records(s.database,"SELECT name FROM lambda_functions WHERE name='failed'")
    execute(s.database,'DROP TRIGGER fail_creation')


def test_actual_legacy_local_image_owner_is_preserved(emulator,services,tmp_path):
    legacy=os.environ.get('AWS_MOCK_LAMBDA_ECR_LEGACY_BINARY');source=os.environ.get('AWS_MOCK_LAMBDA_BINARY');full=os.environ.get('AWS_MOCK_LAMBDA_ECR_FULL_BINARY')
    if not all([legacy,source,full]):pytest.skip('Set legacy, standalone and full Lambda executables')
    _,ee,_=services('ecr');remote=client(ee);remote.create_repository(repositoryName='images');push(remote,'images',version=99)
    process,endpoint,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=legacy)
    ecr=client(endpoint);api=client(endpoint,service='lambda');uri=ecr.create_repository(repositoryName='images')['repository']['repositoryUri']
    first,_=push(ecr,'images');create(api,uri+':latest',Publish=True)
    assert all('Owner' not in json.loads(code) for code, in records(database,'SELECT code FROM lambda_functions'))
    process.terminate();process.wait(timeout=20);process,_,_=emulator(executable=source)
    assert api.get_function(FunctionName='image')['Code']['ResolvedImageUri']==uri+'@'+first
    with pytest.raises(ClientError):api.update_function_code(FunctionName='image',ImageUri=uri+':latest')
    with pytest.raises(ClientError):create(api,uri+':latest',name='local-owner')
    process.terminate();process.wait(timeout=20);emulator(executable=full)
    api.update_function_code(FunctionName='image',ImageUri=uri+':latest')
    assert api.get_function(FunctionName='image')['Code']['ResolvedImageUri']==uri+'@'+first
    assert all('Owner' not in json.loads(code) for code, in records(database,'SELECT code FROM lambda_functions'))
