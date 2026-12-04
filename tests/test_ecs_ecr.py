import base64
import hashlib
import json
import os
import shutil
import sqlite3
import sys
import subprocess
import time
import uuid

import pytest
from test_ecr import client, INDEX, sha
from test_ecs import definition
from test_ecs_runtime import wait

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS')!='1',reason='Requires Docker and cached alpine/socat:1.8.0.3')


@pytest.fixture
def registry(emulator,tmp_path):
    binary=os.environ.get('AWS_MOCK_ECS_BINARY')
    process,endpoint,database=emulator(bind='0.0.0.0',executable=binary)
    port=endpoint.rsplit(':',1)[1];endpoint='http://127.0.0.1:'+port
    ecr=client(endpoint);api=client(endpoint,service='ecs')
    name='ecs-'+uuid.uuid4().hex[:12]
    uri=ecr.create_repository(repositoryName=name)['repository']['repositoryUri']
    owner=hashlib.sha256(str(database.resolve()).encode()).hexdigest()
    helper=None;tags=set()
    config=tmp_path/'docker-config';config.mkdir()
    env={**os.environ,'DOCKER_CONFIG':str(config),'DOCKER_BUILDKIT':'0'}
    def docker(*args,input=None,check=True):
        result=subprocess.run(['docker',*args],input=input,text=True,capture_output=True,env=env,timeout=120)
        if check:assert result.returncode==0,result.stdout+result.stderr
        return result
    build=tmp_path/'build';build.mkdir()
    (build/'Dockerfile').write_text('FROM alpine/socat:1.8.0.3\nCOPY response /response\nCOPY version /version\nENTRYPOINT ["socat", "TCP-LISTEN:8080,fork,reuseaddr", "SYSTEM:cat /response"]\n')
    def push(version,tag='latest'):
        body='build-'+str(version)+'\n'
        (build/'response').write_bytes(f'HTTP/1.1 200 OK\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n{body}'.encode())
        (build/'version').write_text(str(version))
        target=uri+':'+tag;tags.add(target)
        docker('build','--pull=false','--label','aws-emulated.test.ecs-ecr='+name,'-t',target,str(build))
        docker('push',target)
        return ecr.describe_images(repositoryName=name,imageIds=[{'imageTag':tag}])['imageDetails'][0]['imageDigest']
    try:
        helper=docker('run','-d','--network','host','--label','aws-emulated.test.ecs-ecr='+name,'alpine/socat:1.8.0.3',f'TCP-LISTEN:{port},fork,reuseaddr',f'TCP:{os.environ.get("AWS_MOCK_TEST_ECR_HOST","10.0.2.2")}:{port}').stdout.strip()
        token=ecr.get_authorization_token()['authorizationData'][0]['authorizationToken']
        docker('login','127.0.0.1:'+port,'--username','AWS','--password-stdin',input=base64.b64decode(token).decode().split(':',1)[1])
        api.create_cluster(clusterName='app')
        yield api,ecr,uri,name,push,docker,database,endpoint,owner,process
    finally:
        emulator.stop()
        ids=docker('ps','-aq','--filter','label=aws-emulated.ecs.owner='+owner).stdout.split()
        if ids:docker('rm','-fv',*ids)
        if helper:docker('rm','-f',helper)
        owned=docker('image','ls','--format','{{.Repository}}:{{.Tag}}','--filter','reference=aws-emulated-ecs-'+owner+':*').stdout.split()
        if owned:docker('image','rm',*owned)
        if tags:docker('image','rm','-f',*tags,check=False)
        images=docker('image','ls','-q','--filter','label=aws-emulated.test.ecs-ecr='+name).stdout.split()
        if images:docker('image','rm','-f',*sorted(set(images)))


def task(api,image,family='app'):
    value=definition(api,family=family,networkMode='bridge',containerDefinitions=[{'name':'web','image':image,'memory':64,'stopTimeout':1}])
    arn=api.run_task(cluster='app',taskDefinition=value['taskDefinitionArn'])['tasks'][0]['taskArn']
    return arn


def http(docker,task):
    return docker('exec','-i',task['containers'][0]['runtimeId'],'socat','-t','10','-','TCP:127.0.0.1:8080',input='GET / HTTP/1.1\r\nHost: localhost\r\n\r\n').stdout


def cleaned(docker,owner,digest):
    tag='aws-emulated-ecs-'+owner+':'+digest.removeprefix('sha256:')
    deadline=time.monotonic()+10
    while time.monotonic()<deadline:
        if docker('image','inspect',tag,check=False).returncode!=0:return
        time.sleep(.05)
    raise AssertionError('Imported image was not cleaned: '+tag)


def test_real_images_tag_updates_crash_adoption_and_shared_cleanup(registry,emulator):
    api,ecr,uri,repo,push,docker,database,endpoint,owner,process=registry
    first=push(1)
    first_arn=task(api,uri+':latest')
    one=wait(api,first_arn,'RUNNING')
    assert one['containers'][0]['imageDigest']==first
    assert http(docker,one).endswith('build-1\n')
    second=push(2)
    second_arn=task(api,uri+':latest')
    two=wait(api,second_arn,'RUNNING')
    assert two['containers'][0]['imageDigest']==second
    assert http(docker,two).endswith('build-2\n')
    assert http(docker,one).endswith('build-1\n')
    process.kill();process.wait(timeout=15)
    binary=os.environ.get('AWS_MOCK_ECS_NO_ECR_BINARY') or os.environ.get('AWS_MOCK_ECS_BINARY')
    emulator(executable=binary)
    assert wait(api,first_arn,'RUNNING')['containers'][0]['runtimeId']==one['containers'][0]['runtimeId']
    assert wait(api,second_arn,'RUNNING')['containers'][0]['runtimeId']==two['containers'][0]['runtimeId']
    assert http(docker,one).endswith('build-1\n')
    pending=task(api,uri+':latest')
    if os.environ.get('AWS_MOCK_ECS_NO_ECR_BINARY'):
        time.sleep(1)
        assert api.describe_tasks(cluster='app',tasks=[pending])['tasks'][0]['lastStatus']=='PENDING'
        api.stop_task(cluster='app',task=first_arn)
        wait(api,first_arn,'STOPPED');cleaned(docker,owner,first)
        emulator.stop();emulator(executable=os.environ.get('AWS_MOCK_ECS_BINARY'))
    three=wait(api,pending,'RUNNING')
    assert three['containers'][0]['imageDigest']==second
    assert http(docker,three).endswith('build-2\n')
    api.stop_task(cluster='app',task=first_arn)
    wait(api,first_arn,'STOPPED');cleaned(docker,owner,first)
    api.stop_task(cluster='app',task=second_arn)
    wait(api,second_arn,'STOPPED')
    assert http(docker,three).endswith('build-2\n')
    assert docker('image','inspect','aws-emulated-ecs-'+owner+':'+second.removeprefix('sha256:'),check=False).returncode==0
    ecr.delete_repository(repositoryName=repo,force=True)
    assert http(docker,three).endswith('build-2\n')
    failed=task(api,uri+':latest')
    assert wait(api,failed,'STOPPED')['stopCode']=='TaskFailedToStart'
    api.stop_task(cluster='app',task=pending)
    wait(api,pending,'STOPPED');cleaned(docker,owner,second)
    api.delete_cluster(cluster='app')


def test_index_platform_selection_and_aws_image_uri(registry):
    api,ecr,uri,repo,push,docker,database,endpoint,owner,_=registry
    digest=push(3)
    image=ecr.batch_get_image(repositoryName=repo,imageIds=[{'imageDigest':digest}])['images'][0]
    index=json.dumps({'schemaVersion':2,'mediaType':INDEX,'manifests':[{'digest':digest,'size':len(image['imageManifest']),'mediaType':image['imageManifestMediaType'],'platform':{'os':'linux','architecture':'amd64'}}]})
    ecr.put_image(repositoryName=repo,imageManifest=index,imageTag='multi')
    arn=task(api,'000000000000.dkr.ecr.us-east-1.amazonaws.com/'+repo+':multi')
    running=wait(api,arn,'RUNNING')
    assert running['containers'][0]['imageDigest']==sha(index.encode())
    assert http(docker,running).endswith('build-3\n')
    api.stop_task(cluster='app',task=arn)
    wait(api,arn,'STOPPED');cleaned(docker,owner,digest)


def test_crash_during_image_load_retains_pinned_digest(registry,emulator,tmp_path):
    api,ecr,uri,repo,push,docker,database,endpoint,owner,_=registry
    first=push(1)
    second=push(2,tag='next')
    next_image=ecr.batch_get_image(repositoryName=repo,imageIds=[{'imageDigest':second}])['images'][0]
    emulator.stop()
    marker=tmp_path/'load-started'
    finished=tmp_path/'load-wrapper-exited'
    wrapper=tmp_path/'docker-paused'
    executable=shutil.which('docker')
    wrapper.write_text(f'''#!{sys.executable}
import os,sys,time
from pathlib import Path
if sys.argv[1:]==['load']:
 parent=os.getppid()
 Path({str(marker)!r}).touch()
 while os.getppid()==parent: time.sleep(.05)
 Path({str(finished)!r}).touch()
 sys.exit(1)
os.execv({executable!r},[{executable!r},*sys.argv[1:]])
''')
    wrapper.chmod(0o755)
    process,_,_=emulator('--docker',str(wrapper),executable=os.environ.get('AWS_MOCK_ECS_BINARY'))
    arn=task(api,uri+':latest')
    deadline=time.monotonic()+15
    while not marker.exists() and time.monotonic()<deadline:time.sleep(.05)
    assert marker.exists(),database.with_name('server.log').read_text()
    with sqlite3.connect(database) as db:
        saved=json.loads(db.execute('SELECT internal FROM ecs_tasks WHERE arn=?',[arn]).fetchone()[0])
        assert saved['images']['web']['Digest']==first
    assert docker('ps','-aq','--filter','label=aws-emulated.ecs.owner='+owner).stdout.strip()==''
    ecr.put_image(repositoryName=repo,imageManifest=next_image['imageManifest'],imageTag='latest')
    process.kill();process.wait(timeout=15)
    deadline=time.monotonic()+5
    while not finished.exists() and time.monotonic()<deadline:time.sleep(.05)
    assert finished.exists()
    emulator('--docker',executable,executable=os.environ.get('AWS_MOCK_ECS_BINARY'))
    restored=wait(api,arn,'RUNNING')
    assert restored['containers'][0]['imageDigest']==first
    assert http(docker,restored).endswith('build-1\n')
    api.stop_task(cluster='app',task=arn)
    wait(api,arn,'STOPPED');cleaned(docker,owner,first)


def test_pin_write_failure_never_launches_uncommitted_image(registry):
    api,ecr,uri,repo,push,docker,database,endpoint,owner,_=registry
    digest=push(1)
    with sqlite3.connect(database) as db:
        db.execute("""CREATE TRIGGER fail_image_pin BEFORE UPDATE OF internal ON ecs_tasks
            WHEN json_extract(NEW.internal,'$.images') IS NOT NULL
            BEGIN SELECT RAISE(FAIL,'injected image pin failure'); END""")
    arn=task(api,uri+':latest')
    stopped=wait(api,arn,'STOPPED')
    assert stopped['stopCode']=='TaskFailedToStart'
    assert stopped['stoppedReason']=='Database operation failed'
    assert 'injected image pin failure' in database.with_name('server.log').read_text()
    with sqlite3.connect(database) as db:
        saved=json.loads(db.execute('SELECT internal FROM ecs_tasks WHERE arn=?',[arn]).fetchone()[0])
        assert not saved.get('images')
        db.execute('DROP TRIGGER fail_image_pin')
    assert docker('ps','-aq','--filter','label=aws-emulated.ecs.owner='+owner).stdout.strip()==''
    cleaned(docker,owner,digest)
    retry=task(api,uri+':latest')
    assert http(docker,wait(api,retry,'RUNNING')).endswith('build-1\n')
    api.stop_task(cluster='app',task=retry)
    wait(api,retry,'STOPPED');cleaned(docker,owner,digest)
