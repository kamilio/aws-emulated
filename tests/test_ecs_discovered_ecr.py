"""Real ECS image workloads keep ECR ownership, digest pins and bytes in separate stores."""
import base64
import hashlib
import json
import os
import subprocess
import uuid
from types import SimpleNamespace

import pytest

from test_autoscaling_discovered_tracking import cw_delay
from test_discovered_logs import services, until, events
from test_ecr import client, INDEX, sha
from test_ecs import definition
from test_ecs_ecr import http, cleaned, registry
from test_ecs_ecr_services import service_definition, tasks
from test_ecs_runtime import wait, empty
from test_ecs_services import settled
from test_scheduler import records, execute
from test_service_discovery import publish

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS')!='1',reason='Requires native ECS runtime and cached alpine/socat')


@pytest.fixture
def independent_images(services,emulator,tmp_path):
    peers={name:services(name) for name in ['ecr','logs','sts']}
    ep,ee,ed=peers['ecr']
    binary=os.environ.get('AWS_MOCK_ECS_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_ECS_BINARY to ECS-only build')
    process,endpoint,database=emulator(executable=binary)
    services.endpoints['ecs']=endpoint;publish(tmp_path,services.endpoints)
    s=SimpleNamespace(peers=peers,process=process,endpoint=endpoint,database=database,root=tmp_path,api=client(endpoint,service='ecs'),ecr=client(ee),ecr_process=ep,ecr_endpoint=ee,ecr_database=ed,logs=client(services.endpoints['logs'],service='logs'),owner=hashlib.sha256(str(database.resolve()).encode()).hexdigest())
    def restart(executable=None,discovery=True):
        if s.process.poll() is None:s.process.kill();s.process.wait(timeout=10)
        args=['--endpoint',endpoint.replace('127.0.0.1',os.environ.get('AWS_MOCK_TEST_ECS_HOST','127.0.0.1'))]
        if discovery:args+=['--service-endpoints',str(tmp_path/'endpoints.json')]
        s.process,_,_=emulator(*args,executable=executable or binary)
    s.restart=restart;s.restart();s.api.create_cluster(clusterName='app')
    s.repo='independent-'+uuid.uuid4().hex[:12];s.uri=s.ecr.create_repository(repositoryName=s.repo)['repository']['repositoryUri']
    config=tmp_path/'docker-config';config.mkdir();env={**os.environ,'DOCKER_CONFIG':str(config),'DOCKER_BUILDKIT':'0'}
    def docker(*args,input=None,check=True):
        result=subprocess.run(['docker',*args],input=input,text=True,capture_output=True,env=env,timeout=120)
        if check:assert result.returncode==0,result.stdout+result.stderr
        return result
    s.docker=docker;tags=set();helper=None
    build=tmp_path/'build';build.mkdir()
    (build/'Dockerfile').write_text('FROM alpine/socat:1.8.0.3\nCOPY response /response\nCOPY version /version\nENTRYPOINT ["socat", "-d", "-d", "TCP-LISTEN:8080,fork,reuseaddr", "SYSTEM:cat /response"]\n')
    def push(version,tag='latest'):
        body=f'build-{version}\n';(build/'version').write_text(str(version))
        (build/'response').write_bytes(f'HTTP/1.1 200 OK\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n{body}'.encode())
        target=s.uri+':'+tag;tags.add(target)
        docker('build','--pull=false','--label','aws-emulated.test.ecs-ecr='+s.repo,'-t',target,str(build));docker('push',target)
        return s.ecr.describe_images(repositoryName=s.repo,imageIds=[{'imageTag':tag}])['imageDetails'][0]['imageDigest']
    s.push=push
    try:
        port=ee.rsplit(':',1)[1]
        helper=docker('run','-d','--network','host','alpine/socat:1.8.0.3',f'TCP-LISTEN:{port},fork,reuseaddr',f'TCP:{os.environ.get("AWS_MOCK_TEST_ECR_HOST","10.0.2.2")}:{port}').stdout.strip()
        token=s.ecr.get_authorization_token()['authorizationData'][0]['authorizationToken']
        docker('login','127.0.0.1:'+port,'--username','AWS','--password-stdin',input=base64.b64decode(token).decode().split(':',1)[1])
        yield s
    finally:
        emulator.stop()
        ids=docker('ps','-aq','--filter','label=aws-emulated.ecs.owner='+s.owner).stdout.split()
        if ids:docker('rm','-fv',*ids)
        if helper:docker('rm','-f',helper)
        owned=docker('image','ls','--format','{{.Repository}}:{{.Tag}}','--filter','reference=aws-emulated-ecs-'+s.owner+':*').stdout.split()
        if owned:docker('image','rm',*owned)
        if tags:docker('image','rm','-f',*tags,check=False)
        images=docker('image','ls','-q','--filter','label=aws-emulated.test.ecs-ecr='+s.repo).stdout.split()
        if images:docker('image','rm','-f',*sorted(set(images)))


def run(s,image=None):
    revision=definition(s.api,networkMode='bridge',containerDefinitions=[{'name':'web','image':image or s.uri+':latest','memory':64,'stopTimeout':1}])
    return s.api.run_task(cluster='app',taskDefinition=revision['taskDefinitionArn'])['tasks'][0]['taskArn']


def stopped(s,arn):
    s.api.stop_task(cluster='app',task=arn);wait(s.api,arn,'STOPPED')


def test_service_pins_scaling_restarts_outage_rollout_and_cleanup(independent_images,services):
    s=independent_images;first=s.push(1)
    selected=service_definition(s.api,s.uri)
    s.api.create_service(cluster='app',serviceName='web',taskDefinition=selected,desiredCount=1);settled(s.api)
    assert http(s.docker,tasks(s.api)[0]).endswith('build-1\n')
    second=s.push(2);s.api.update_service(cluster='app',service='web',desiredCount=2);settled(s.api)
    assert {t['containers'][0]['imageDigest'] for t in tasks(s.api)}=={first}
    native={t['taskArn']:t['containers'][0]['runtimeId'] for t in tasks(s.api)}
    s.restart();s.ecr_process.kill();s.ecr_process.wait(timeout=10)
    assert {t['taskArn']:t['containers'][0]['runtimeId'] for t in tasks(s.api)}==native
    for task in tasks(s.api):assert http(s.docker,task).endswith('build-1\n')
    s.api.update_service(cluster='app',service='web',desiredCount=3)
    until(lambda:len(tasks(s.api))==3)
    assert len([t for t in tasks(s.api) if t['lastStatus']=='RUNNING'])==2
    s.ecr_process,_,_=services('ecr');settled(s.api)
    assert {t['containers'][0]['imageDigest'] for t in tasks(s.api)}=={first}
    s.api.update_service(cluster='app',service='web',forceNewDeployment=True,desiredCount=1);settled(s.api)
    assert tasks(s.api)[0]['containers'][0]['imageDigest']==second
    assert http(s.docker,tasks(s.api)[0]).endswith('build-2\n')
    cleaned(s.docker,s.owner,first)
    history=s.api.list_service_deployments(cluster='app',service='web')['serviceDeployments']
    revisions=s.api.describe_service_revisions(serviceRevisionArns=[v['targetServiceRevisionArn'] for v in history])['serviceRevisions']
    assert {v['containerImages'][0]['imageDigest'] for v in revisions}=={first,second}
    assert not records(s.database,"SELECT name FROM sqlite_master WHERE name LIKE 'ecr_%'")
    assert events(s.logs,'/aws/ecs/app')
    s.api.delete_service(cluster='app',service='web',force=True);settled(s.api,inactive=True)
    cleaned(s.docker,s.owner,second);empty(s.owner)


def test_index_and_aws_uri_run_real_platform_image(independent_images):
    s=independent_images;digest=s.push(1)
    saved=s.ecr.batch_get_image(repositoryName=s.repo,imageIds=[{'imageDigest':digest}])['images'][0]
    index=json.dumps({'schemaVersion':2,'mediaType':INDEX,'manifests':[{'digest':digest,'size':len(saved['imageManifest']),'mediaType':saved['imageManifestMediaType'],'platform':{'os':'linux','architecture':'amd64'}}]})
    s.ecr.put_image(repositoryName=s.repo,imageManifest=index,imageTag='multi')
    arn=run(s,'000000000000.dkr.ecr.us-east-1.amazonaws.com/'+s.repo+':multi');task=wait(s.api,arn,'RUNNING')
    assert task['containers'][0]['imageDigest']==sha(index.encode()) and http(s.docker,task).endswith('build-1\n')
    stopped(s,arn);cleaned(s.docker,s.owner,digest)


def test_crash_during_chunk_delivery_preserves_digest_after_tag_move(independent_images,services):
    s=independent_images;first=s.push(1);second=s.push(2,tag='next')
    replacement=s.ecr.batch_get_image(repositoryName=s.repo,imageIds=[{'imageDigest':second}])['images'][0]['imageManifest']
    with cw_delay(s,services,'ReadImageChunk',service='ecr',first_only=True) as (entered,resume,_):
        arn=run(s);assert entered.wait(30)
        pinned=json.loads(records(s.database,'SELECT internal FROM ecs_tasks WHERE arn=?',[arn])[0][0])['images']['web']
        assert pinned['Digest']==first and pinned['Owner']=='ecr'
        s.ecr.put_image(repositoryName=s.repo,imageManifest=replacement,imageTag='latest')
        s.process.kill();s.process.wait(timeout=10);resume.set()
    s.restart();task=wait(s.api,arn,'RUNNING')
    assert task['containers'][0]['imageDigest']==first and http(s.docker,task).endswith('build-1\n')
    stopped(s,arn);cleaned(s.docker,s.owner,first)


def test_cancel_during_resolution_and_failed_pin_never_start_workload(independent_images,services):
    s=independent_images;digest=s.push(1)
    with cw_delay(s,services,'ResolveImage',service='ecr',first_only=True) as (entered,resume,_):
        arn=run(s);assert entered.wait(30)
        s.api.tag_resource(resourceArn=arn,tags=[{'key':'concurrent','value':'kept'}])
        s.api.stop_task(cluster='app',task=arn);resume.set()
    wait(s.api,arn,'STOPPED')
    assert not records(s.database,"SELECT arn FROM ecs_tasks WHERE json_type(internal,'$.images') IS NOT NULL")
    assert not s.docker('ps','-aq','--filter','label=aws-emulated.ecs.owner='+s.owner).stdout.strip()
    execute(s.database,"CREATE TRIGGER fail_pin BEFORE UPDATE OF internal ON ecs_tasks WHEN json_type(new.internal,'$.images') IS NOT NULL BEGIN SELECT RAISE(FAIL,'failed image checkpoint'); END")
    failed=run(s);assert wait(s.api,failed,'STOPPED')['stopCode']=='TaskFailedToStart'
    assert not records(s.database,"SELECT arn FROM ecs_tasks WHERE json_type(internal,'$.images') IS NOT NULL")
    execute(s.database,'DROP TRIGGER fail_pin')
    recovered=run(s);assert http(s.docker,wait(s.api,recovered,'RUNNING')).endswith('build-1\n')
    stopped(s,recovered);cleaned(s.docker,s.owner,digest)


def test_owner_survives_added_local_catalog_and_missing_discovery(independent_images):
    s=independent_images;first=s.push(1);selected=service_definition(s.api,s.uri)
    s.api.create_service(cluster='app',serviceName='web',taskDefinition=selected,desiredCount=1);settled(s.api)
    native=tasks(s.api)[0]['containers'][0]['runtimeId']
    full=os.environ.get('AWS_MOCK_ECS_ECR_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_ECS_ECR_FULL_BINARY')
    s.restart(executable=full);settled(s.api)
    assert records(s.database,'SELECT image_source FROM ecs_task_definitions')==[('ecr',)]
    assert not records(s.database,'SELECT id FROM ecr_repositories')
    assert tasks(s.api)[0]['containers'][0]['runtimeId']==native
    s.restart(discovery=False);s.api.update_service(cluster='app',service='web',desiredCount=2)
    until(lambda:len(tasks(s.api))==2)
    assert len([t for t in tasks(s.api) if t['lastStatus']=='RUNNING'])==1
    s.restart();settled(s.api)
    assert {t['containers'][0]['imageDigest'] for t in tasks(s.api)}=={first}
    s.api.delete_service(cluster='app',service='web',force=True);settled(s.api,inactive=True);cleaned(s.docker,s.owner,first)


def test_disabled_consistency_resolves_each_new_task_from_remote_owner(independent_images):
    s=independent_images;first=s.push(1);selected=service_definition(s.api,s.uri,'disabled')
    s.api.create_service(cluster='app',serviceName='web',taskDefinition=selected,desiredCount=1);settled(s.api)
    second=s.push(2);s.api.update_service(cluster='app',service='web',desiredCount=2);settled(s.api)
    assert {t['containers'][0]['imageDigest'] for t in tasks(s.api)}=={first,second}
    assert {http(s.docker,t).splitlines()[-1] for t in tasks(s.api)}=={'build-1','build-2'}
    s.api.delete_service(cluster='app',service='web',force=True);settled(s.api,inactive=True)
    cleaned(s.docker,s.owner,first);cleaned(s.docker,s.owner,second)


def test_legacy_local_images_survive_upgrade_and_module_removal(emulator,request,monkeypatch):
    from test_ecs_ecr import task as local_task
    legacy=os.environ.get('AWS_MOCK_ECS_ECR_LEGACY_BINARY')
    full=os.environ.get('AWS_MOCK_ECS_ECR_FULL_BINARY')
    source=os.environ.get('AWS_MOCK_ECS_NO_ECR_BINARY')
    if not all([legacy,full,source]):pytest.skip('Set legacy, full and ECS/Logs executables')
    monkeypatch.setenv('AWS_MOCK_ECS_BINARY',legacy)
    api,ecr,uri,repo,push,docker,database,endpoint,owner,process=request.getfixturevalue('registry')
    digest=push(1);arn=local_task(api,uri+':latest');running=wait(api,arn,'RUNNING')
    assert not records(database,"SELECT name FROM pragma_table_info('ecs_task_definitions') WHERE name='image_source'")
    process.kill();process.wait(timeout=10);process,_,_=emulator(executable=full)
    assert records(database,'SELECT image_source FROM ecs_task_definitions')==[('local',)]
    assert wait(api,arn,'RUNNING')['containers'][0]['runtimeId']==running['containers'][0]['runtimeId']
    process.kill();process.wait(timeout=10);process,_,_=emulator(executable=source)
    assert http(docker,running).endswith('build-1\n')
    api.stop_task(cluster='app',task=arn);wait(api,arn,'STOPPED');cleaned(docker,owner,digest)
    pending=local_task(api,uri+':latest')
    until(lambda:'Local ECS image startup requires the ECR module' in database.with_name('server.log').read_text())
    assert api.describe_tasks(cluster='app',tasks=[pending])['tasks'][0]['lastStatus']=='PENDING'
    process.kill();process.wait(timeout=10);emulator(executable=full)
    assert http(docker,wait(api,pending,'RUNNING')).endswith('build-1\n')
    api.stop_task(cluster='app',task=pending);wait(api,pending,'STOPPED');cleaned(docker,owner,digest)


def test_owner_outage_during_transfer_retries_original_pin(independent_images,services):
    s=independent_images;first=s.push(1);second=s.push(2,tag='next')
    replacement=s.ecr.batch_get_image(repositoryName=s.repo,imageIds=[{'imageDigest':second}])['images'][0]['imageManifest']
    with cw_delay(s,services,'ReadImageChunk',service='ecr',first_only=True) as (entered,resume,_):
        arn=run(s);assert entered.wait(30)
        s.ecr.put_image(repositoryName=s.repo,imageManifest=replacement,imageTag='latest')
        s.ecr_process.kill();s.ecr_process.wait(timeout=10);resume.set()
        until(lambda:'TaskImageStateUnavailable' in s.database.with_name('server.log').read_text())
        task=s.api.describe_tasks(cluster='app',tasks=[arn])['tasks'][0]
        assert task['lastStatus']=='PENDING'
        assert not s.docker('ps','-aq','--filter','label=aws-emulated.ecs.owner='+s.owner).stdout.strip()
    s.ecr_process,_,_=services('ecr')
    task=wait(s.api,arn,'RUNNING')
    assert task['containers'][0]['imageDigest']==first and http(s.docker,task).endswith('build-1\n')
    stopped(s,arn);cleaned(s.docker,s.owner,first)


def test_corrupted_remote_bytes_never_start_workload(independent_images,services):
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    import requests
    s=independent_images;digest=s.push(1);corrupted=threading.Event()
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def do_POST(self):
            data=self.rfile.read(int(self.headers['content-length']))
            response=requests.post(s.ecr_endpoint,data=data,headers={k:v for k,v in self.headers.items() if k.lower() not in ['host','content-length']},timeout=10)
            body=response.content
            if self.headers.get('x-amz-target','').endswith('ReadImageChunk') and not corrupted.is_set():
                result=response.json();chunk=bytearray(base64.b64decode(result['Data']));chunk[-1]^=1
                result['Data']=base64.b64encode(chunk).decode();body=json.dumps(result).encode();corrupted.set()
            self.send_response(response.status_code);self.send_header('content-length',str(len(body)));self.end_headers()
            try:self.wfile.write(body)
            except (BrokenPipeError,ConnectionResetError):pass
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
    thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    publish(s.root,dict(services.endpoints,ecr=f'http://127.0.0.1:{server.server_port}'))
    try:
        arn=run(s);task=wait(s.api,arn,'STOPPED')
        assert corrupted.is_set() and task['stopCode']=='TaskFailedToStart'
        assert 'digest mismatch' in task['stoppedReason']
        assert not s.docker('ps','-aq','--filter','label=aws-emulated.ecs.owner='+s.owner).stdout.strip()
        cleaned(s.docker,s.owner,digest)
    finally:
        server.shutdown();server.server_close();thread.join(timeout=5);publish(s.root,services.endpoints)
    recovered=run(s);assert http(s.docker,wait(s.api,recovered,'RUNNING')).endswith('build-1\n')
    stopped(s,recovered);cleaned(s.docker,s.owner,digest)
