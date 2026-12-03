"""Function and layer ZIP deployments snapshot an independently owned S3 object."""
import json
import os
import subprocess
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace

import pytest
import requests
from botocore.exceptions import ClientError

from test_discovered_logs import services, until, events
from test_lambda_s3 import client, create, downloaded
from test_lambda import deployment
from test_lambda_layers import archive
from test_lambda_runtime import invoke
from test_scheduler import records, execute
from test_service_discovery import publish


@pytest.fixture
def independent_packages(services,emulator,tmp_path):
    sp,se,sd=services('s3');_,le,_=services('logs')
    binary=os.environ.get('AWS_MOCK_LAMBDA_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_LAMBDA_BINARY to standalone Lambda')
    process,endpoint,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=binary)
    services.endpoints['lambda']=endpoint;publish(tmp_path,services.endpoints)
    s=SimpleNamespace(root=tmp_path,process=process,endpoint=endpoint,database=database,api=client(endpoint,'lambda'),s3=client(se,'s3'),s3_process=sp,s3_endpoint=se,s3_database=sd,logs=client(le,'logs'),s3_binary=None)
    extras=[]
    def restart(executable=None,discovery=True):
        if s.process.poll() is None:s.process.terminate();s.process.wait(timeout=20)
        args=['--service-endpoints',str(tmp_path/'endpoints.json')] if discovery else ['--endpoint',endpoint]
        s.process,_,_=emulator(*args,executable=executable or binary)
    def restart_s3(executable=None):
        if s.s3_process.poll() is None:s.s3_process.terminate();s.s3_process.wait(timeout=20)
        s.s3_binary=executable or s.s3_binary
        if s.s3_binary:
            with sd.with_name('server.log').open('a') as output:
                s.s3_process=subprocess.Popen([s.s3_binary,'--bind',se.removeprefix('http://'),'--data',str(sd),'--service-endpoints',str(tmp_path/'endpoints.json')],stdout=output,stderr=output)
            extras.append(s.s3_process)
            def ready():
                assert s.s3_process.poll() is None,sd.with_name('server.log').read_text()
                try:return requests.get(se+'/health',timeout=1).status_code==200
                except requests.ConnectionError:return False
            until(ready);services.endpoints['kms']=se;publish(tmp_path,services.endpoints)
        else:s.s3_process,_,_=services('s3')
    s.restart=restart;s.restart_s3=restart_s3
    s.s3.create_bucket(Bucket='packages')
    try:yield s
    finally:
        emulator.stop()
        for process in extras:
            if process.poll() is None:process.terminate();process.wait(timeout=20)


@contextmanager
def delayed_object(s,services,transform=None,declared_length=None):
    entered,release=threading.Event(),threading.Event();calls=[]
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def do_GET(self):
            calls.append(self.path);selected=len(calls)==1
            response=requests.get(s.s3_endpoint+self.path,headers={k:v for k,v in self.headers.items() if k.lower()!='host'},timeout=10)
            body=response.content
            if selected:
                if transform:body=transform(body)
                entered.set();release.wait(12)
            self.send_response(response.status_code);self.send_header('content-length',str(declared_length if declared_length is not None else len(body)));self.end_headers()
            try:self.wfile.write(body)
            except (BrokenPipeError,ConnectionResetError):pass
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler);thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    publish(s.root,dict(services.endpoints,s3=f'http://127.0.0.1:{server.server_port}'))
    try:yield entered,release,calls
    finally:release.set();server.shutdown();server.server_close();thread.join(timeout=5);publish(s.root,services.endpoints)


def test_versioned_packages_native_execution_logs_and_source_deletion(independent_packages):
    s=independent_packages;s.s3.put_bucket_versioning(Bucket='packages',VersioningConfiguration={'Status':'Enabled'})
    key='releases/a + %雪.zip'
    first=deployment('def handler(event,context):\n print("package-one",flush=True)\n return "one"\n');second=deployment('def handler(event,context):\n return "two"\n')
    version=s.s3.put_object(Bucket='packages',Key=key,Body=first)['VersionId'];s.s3.put_object(Bucket='packages',Key=key,Body=second)
    source={'S3Bucket':'packages','S3Key':key,'S3ObjectVersion':version}
    create(s.api,'app',source,Publish=True)
    assert downloaded(s.api,'app')==first and invoke(s.api,'app')[1]=='one'
    until(lambda:any('package-one' in e['message'] for e in events(s.logs,'/aws/lambda/app')))
    s.api.update_function_code(FunctionName='app',S3Bucket='packages',S3Key=key,Publish=True)
    assert invoke(s.api,'app')[1]=='two' and invoke(s.api,'app',Qualifier='1')[1]=='one'
    revision=s.api.get_function_configuration(FunctionName='app')['RevisionId'];marker=s.s3.delete_object(Bucket='packages',Key=key)['VersionId']
    for value in [None,marker,'missing']:
        with pytest.raises(ClientError):s.api.update_function_code(FunctionName='app',S3Bucket='packages',S3Key=key,**({'S3ObjectVersion':value} if value else {}))
        assert s.api.get_function_configuration(FunctionName='app')['RevisionId']==revision
    s.api.update_function_code(FunctionName='app',**source)
    for kind in ['Versions','DeleteMarkers']:
        for item in s.s3.list_object_versions(Bucket='packages').get(kind,[]):s.s3.delete_object(Bucket='packages',Key=key,VersionId=item['VersionId'])
    s.s3.delete_bucket(Bucket='packages');s.restart();s.restart_s3()
    assert invoke(s.api,'app')[1]=='one' and invoke(s.api,'app',Qualifier='2')[1]=='two'
    assert not records(s.database,"SELECT name FROM sqlite_master WHERE name LIKE 's3_%' OR name LIKE 'kms_%'")


def test_layers_keep_versions_owners_and_native_imports(independent_packages):
    s=independent_packages;body=archive({'python/shared.py':'VALUE="layer-one"'})
    s.s3.put_object(Bucket='packages',Key='layer.zip',Body=body)
    first=s.api.publish_layer_version(LayerName='deps',Content={'S3Bucket':'packages','S3Key':'layer.zip','S3ObjectVersion':'null'})
    create(s.api,'app',{'ZipFile':deployment('import shared\ndef handler(event,context):\n return shared.VALUE\n')},Layers=[first['LayerVersionArn']],Publish=True)
    assert invoke(s.api,'app')[1]=='layer-one'
    full=os.environ.get('AWS_MOCK_LAMBDA_S3_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_LAMBDA_S3_FULL_BINARY')
    s.restart(executable=full)
    s.s3.put_object(Bucket='packages',Key='layer.zip',Body=archive({'python/shared.py':'VALUE="layer-two"'}))
    second=s.api.publish_layer_version(LayerName='deps',Content={'S3Bucket':'packages','S3Key':'layer.zip'})
    s.api.update_function_configuration(FunctionName='app',Layers=[second['LayerVersionArn']])
    assert invoke(s.api,'app')[1]=='layer-two' and invoke(s.api,'app',Qualifier='1')[1]=='layer-one'
    assert records(s.database,'SELECT DISTINCT s3_source FROM lambda_layers')==[('s3',)]
    s.api.delete_layer_version(LayerName='deps',VersionNumber=1)
    s.s3.delete_object(Bucket='packages',Key='layer.zip');s.s3.delete_bucket(Bucket='packages');s.restart()
    assert invoke(s.api,'app',Qualifier='1')[1]=='layer-one'


@pytest.mark.parametrize('change',['configuration','recreate','tags','checkpoint','source-replaced','corrupt'])
def test_remote_snapshot_rechecks_destination_and_preserves_failed_updates(independent_packages,services,change):
    s=independent_packages;first=deployment();second=deployment('def handler(event,context):\n return "new"\n')
    s.s3.put_object(Bucket='packages',Key='app.zip',Body=first);source={'S3Bucket':'packages','S3Key':'app.zip'}
    original=create(s.api,'app',source);s.s3.put_object(Bucket='packages',Key='app.zip',Body=second)
    with delayed_object(s,services,(lambda _:b'corrupt ZIP') if change=='corrupt' else None) as (entered,resume,_):
        with ThreadPoolExecutor() as pool:
            future=pool.submit(s.api.update_function_code,FunctionName='app',Publish=True,**source);assert entered.wait(10)
            if change=='configuration':s.api.update_function_configuration(FunctionName='app',Description='concurrent')
            elif change=='recreate':s.api.delete_function(FunctionName='app');create(s.api,'app',{'ZipFile':first})
            elif change=='tags':s.api.tag_resource(Resource=original['FunctionArn'],Tags={'concurrent':'kept'})
            elif change=='checkpoint':execute(s.database,"CREATE TRIGGER fail_package BEFORE UPDATE ON lambda_functions BEGIN SELECT RAISE(ABORT,'package checkpoint failed'); END")
            elif change=='source-replaced':s.s3.put_object(Bucket='packages',Key='app.zip',Body=b'bad replacement')
            resume.set()
            if change in ['configuration','recreate','checkpoint','corrupt']:
                with pytest.raises(ClientError):future.result(timeout=15)
                assert downloaded(s.api,'app')==first
                assert len(s.api.list_versions_by_function(FunctionName='app')['Versions'])==1
            else:assert future.result(timeout=15)['Version']=='1' and downloaded(s.api,'app')==second
    if change=='tags':assert s.api.list_tags(Resource=original['FunctionArn'])['Tags']=={'concurrent':'kept'}
    if change=='configuration':assert s.api.get_function_configuration(FunctionName='app')['Description']=='concurrent'
    if change=='checkpoint':execute(s.database,'DROP TRIGGER fail_package')


def test_missing_source_scope_invalid_zip_and_outages_preserve_state(independent_packages):
    s=independent_packages;body=deployment();s.s3.put_object(Bucket='packages',Key='app.zip',Body=body);source={'S3Bucket':'packages','S3Key':'app.zip'}
    original=create(s.api,'app',source)
    for account,region,bucket in [('111111111111','us-east-1','foreign'),('000000000000','eu-west-1','other-region')]:
        other=client(s.s3_endpoint,'s3',account=account,region=region)
        other.create_bucket(Bucket=bucket,**({'CreateBucketConfiguration':{'LocationConstraint':region}} if region!='us-east-1' else {}));other.put_object(Bucket=bucket,Key='app.zip',Body=body)
        with pytest.raises(ClientError):s.api.update_function_code(FunctionName='app',S3Bucket=bucket,S3Key='app.zip')
    for key,data in [('bad',b'invalid'),('unsafe',deployment(path='../escape.py'))]:
        s.s3.put_object(Bucket='packages',Key=key,Body=data)
        with pytest.raises(ClientError):s.api.update_function_code(FunctionName='app',S3Bucket='packages',S3Key=key)
        with pytest.raises(ClientError):s.api.publish_layer_version(LayerName='failed',Content={'S3Bucket':'packages','S3Key':key})
    s.s3_process.kill();s.s3_process.wait(timeout=10)
    with pytest.raises(ClientError):s.api.update_function_code(FunctionName='app',**source)
    with pytest.raises(ClientError):s.api.publish_layer_version(LayerName='failed',Content=source)
    assert s.api.get_function_configuration(FunctionName='app')['RevisionId']==original['RevisionId']
    assert invoke(s.api,'app')[1]=={}
    s.restart_s3();s.api.update_function_code(FunctionName='app',**source)
    assert s.api.list_layers()['Layers']==[]


def test_saved_remote_owners_survive_module_addition_and_discovery_removal(independent_packages):
    s=independent_packages;source={'S3Bucket':'packages','S3Key':'app.zip'};body=deployment()
    s.s3.put_object(Bucket='packages',Key='app.zip',Body=body);create(s.api,'app',source,Publish=True)
    full=os.environ.get('AWS_MOCK_LAMBDA_S3_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_LAMBDA_S3_FULL_BINARY')
    s.restart(executable=full)
    assert not records(s.database,'SELECT name FROM s3_buckets')
    s.api.update_function_code(FunctionName='app',**source)
    assert records(s.database,'SELECT DISTINCT s3_source FROM lambda_functions')==[('s3',)]
    with pytest.raises(ClientError):create(s.api,'new-local',source)
    s.restart(discovery=False)
    with pytest.raises(ClientError):s.api.update_function_code(FunctionName='app',**source)
    assert downloaded(s.api,'app')==body
    s.restart();s.api.update_function_code(FunctionName='app',**source)


def test_encrypted_source_is_decrypted_by_s3_and_snapshotted(independent_packages):
    s=independent_packages;binary=os.environ.get('AWS_MOCK_S3_KMS_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_S3_KMS_BINARY')
    s.restart_s3(binary);kms=client(s.s3_endpoint,'kms');key=kms.create_key()['KeyMetadata']['Arn']
    code=deployment('def handler(event,context):\n return "decrypted"\n');layer=archive({'python/shared.py':'VALUE="encrypted-layer"'})
    for name,body in [('app.zip',code),('layer.zip',layer)]:s.s3.put_object(Bucket='packages',Key=name,Body=body,ServerSideEncryption='aws:kms',SSEKMSKeyId=key)
    create(s.api,'app',{'S3Bucket':'packages','S3Key':'app.zip'},Publish=True)
    published=s.api.publish_layer_version(LayerName='deps',Content={'S3Bucket':'packages','S3Key':'layer.zip'})
    s.restart_s3();kms.disable_key(KeyId=key)
    for operation,args in [(s.api.update_function_code,{'FunctionName':'app','S3Bucket':'packages','S3Key':'app.zip'}),(s.api.publish_layer_version,{'LayerName':'deps','Content':{'S3Bucket':'packages','S3Key':'layer.zip'}})]:
        with pytest.raises(ClientError,match='KMS.DisabledException'):operation(**args)
    s.restart();assert invoke(s.api,'app')[1]=='decrypted' and downloaded(s.api,'app',Qualifier='1')==code
    assert requests.get(s.api.get_layer_version(LayerName='deps',VersionNumber=published['Version'])['Content']['Location']).content==layer
    assert not records(s.database,"SELECT name FROM sqlite_master WHERE name LIKE 'kms_%' OR name LIKE 's3_%'")


def test_layer_publication_concurrency_and_failed_writes(independent_packages,services):
    s=independent_packages;first=archive({'python/shared.py':'VALUE="first"'});second=archive({'python/shared.py':'VALUE="second"'})
    s.s3.put_object(Bucket='packages',Key='layer.zip',Body=first);source={'S3Bucket':'packages','S3Key':'layer.zip'}
    with delayed_object(s,services) as (entered,resume,_):
        with ThreadPoolExecutor() as pool:
            future=pool.submit(s.api.publish_layer_version,LayerName='deps',Content=source);assert entered.wait(10)
            s.s3.put_object(Bucket='packages',Key='layer.zip',Body=second)
            assert s.api.publish_layer_version(LayerName='deps',Content=source)['Version']==1
            resume.set();assert future.result(timeout=15)['Version']==2
    for version,body in [(1,second),(2,first)]:
        assert requests.get(s.api.get_layer_version(LayerName='deps',VersionNumber=version)['Content']['Location']).content==body
    execute(s.database,"CREATE TRIGGER fail_layer BEFORE INSERT ON lambda_layers BEGIN SELECT RAISE(ABORT,'layer checkpoint failed'); END")
    with pytest.raises(ClientError):s.api.publish_layer_version(LayerName='deps',Content=source)
    assert len(s.api.list_layer_versions(LayerName='deps')['LayerVersions'])==2
    execute(s.database,'DROP TRIGGER fail_layer')
    assert s.api.publish_layer_version(LayerName='deps',Content=source)['Version']==3


def test_large_source_zip_uses_s3_limit_and_keeps_direct_upload_limit(independent_packages):
    import io
    import zipfile
    s=independent_packages;buffer=io.BytesIO()
    with zipfile.ZipFile(buffer,'w',compression=zipfile.ZIP_STORED) as package:
        package.writestr('app.py','def handler(event,context):\n return "large"\n');package.writestr('padding',b'x'*(51*1024*1024))
    body=buffer.getvalue();s.s3.put_object(Bucket='packages',Key='large.zip',Body=body)
    create(s.api,'large',{'S3Bucket':'packages','S3Key':'large.zip'})
    assert downloaded(s.api,'large')==body
    with pytest.raises(ClientError):s.api.update_function_code(FunctionName='large',ZipFile=body)
    assert invoke(s.api,'large')[1]=='large'


def test_legacy_local_sources_remain_local_after_upgrade_and_module_removal(emulator,services,tmp_path):
    legacy=os.environ.get('AWS_MOCK_LAMBDA_S3_LEGACY_BINARY');source=os.environ.get('AWS_MOCK_LAMBDA_BINARY');full=os.environ.get('AWS_MOCK_LAMBDA_S3_FULL_BINARY')
    if not all([legacy,source,full]):pytest.skip('Set legacy, standalone and full Lambda executables')
    _,se,_=services('s3');remote=client(se,'s3');remote.create_bucket(Bucket='packages');remote.put_object(Bucket='packages',Key='app.zip',Body=deployment('def handler(event,context):\n return "remote"\n'))
    process,endpoint,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=legacy)
    s3=client(endpoint,'s3');api=client(endpoint,'lambda');s3.create_bucket(Bucket='packages');body=deployment('def handler(event,context):\n return "local"\n');s3.put_object(Bucket='packages',Key='app.zip',Body=body)
    code={'S3Bucket':'packages','S3Key':'app.zip'};create(api,'app',code,Publish=True)
    api.publish_layer_version(LayerName='deps',Content={'ZipFile':archive({'python/shared.py':'VALUE="local"'})})
    assert not records(database,"SELECT name FROM pragma_table_info('lambda_functions') WHERE name='s3_source'")
    process.terminate();process.wait(timeout=20);process,_,_=emulator(executable=source)
    for table in ['lambda_functions','lambda_layers']:assert records(database,f'SELECT DISTINCT s3_source FROM {table}')==[('local',)]
    assert invoke(api,'app')[1]=='local'
    with pytest.raises(ClientError):api.update_function_code(FunctionName='app',**code)
    with pytest.raises(ClientError):api.publish_layer_version(LayerName='deps',Content=code)
    process.terminate();process.wait(timeout=20);emulator(executable=full)
    api.update_function_code(FunctionName='app',**code);assert downloaded(api,'app')==body


@pytest.mark.parametrize('failure',['oversize','truncated'])
def test_bad_s3_response_length_never_replaces_deployed_code(independent_packages,services,failure):
    s=independent_packages;body=deployment();s.s3.put_object(Bucket='packages',Key='app.zip',Body=body)
    source={'S3Bucket':'packages','S3Key':'app.zip'};original=create(s.api,'app',source)
    declared=129*1024*1024 if failure=='oversize' else len(body)+1
    with delayed_object(s,services,declared_length=declared) as (_,resume,_):
        resume.set()
        with pytest.raises(ClientError):s.api.update_function_code(FunctionName='app',**source)
    assert s.api.get_function_configuration(FunctionName='app')['RevisionId']==original['RevisionId']
    assert downloaded(s.api,'app')==body


def test_legacy_standalone_zip_functions_can_bind_discovered_s3(emulator,services,tmp_path):
    legacy=os.environ.get('AWS_MOCK_LAMBDA_S3_LEGACY_SOURCE_BINARY');source=os.environ.get('AWS_MOCK_LAMBDA_BINARY')
    if not legacy or not source:pytest.skip('Set legacy standalone Lambda executable')
    _,se,_=services('s3');s3=client(se,'s3');s3.create_bucket(Bucket='packages');body=deployment('def handler(event,context):\n return "remote-upgrade"\n');s3.put_object(Bucket='packages',Key='app.zip',Body=body)
    process,endpoint,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=legacy);api=client(endpoint,'lambda');create(api,'app',{'ZipFile':deployment()})
    process.terminate();process.wait(timeout=20);emulator(executable=source)
    assert records(database,'SELECT s3_source FROM lambda_functions')==[('s3',)]
    api.update_function_code(FunctionName='app',S3Bucket='packages',S3Key='app.zip')
    assert invoke(api,'app')[1]=='remote-upgrade'


def test_node_function_and_layer_from_independent_s3_execute_natively(independent_packages):
    s=independent_packages
    s.s3.put_object(Bucket='packages',Key='node-layer.zip',Body=archive({'nodejs/node_modules/shared/index.js':'exports.value="node-package";'}))
    layer=s.api.publish_layer_version(LayerName='node-deps',Content={'S3Bucket':'packages','S3Key':'node-layer.zip'},CompatibleRuntimes=['nodejs22.x'])
    s.s3.put_object(Bucket='packages',Key='node.zip',Body=deployment('exports.handler=async()=>{console.log("node-package");return require("shared").value;};',path='app.js'))
    s.api.create_function(FunctionName='node',Runtime='nodejs22.x',Handler='app.handler',Role='arn:aws:iam::000000000000:role/local',Code={'S3Bucket':'packages','S3Key':'node.zip'},Layers=[layer['LayerVersionArn']],Timeout=10,MemorySize=256)
    assert invoke(s.api,'node')[1]=='node-package'
    until(lambda:any('node-package' in e['message'] for e in events(s.logs,'/aws/lambda/node')))


def test_invalid_sources_are_rejected_before_discovery(independent_packages):
    s=independent_packages;body=deployment()
    original=create(s.api,'app',{'ZipFile':body})
    s.restart(discovery=False)
    source={'S3Bucket':'packages','S3Key':'app.zip'}
    for extra,message in [({'ZipFile':body},'Specify exactly one deployment source'),
                          ({'SourceKMSKeyArn':'arn:aws:kms:us-east-1:000000000000:key/missing'},'SourceKMSKeyArn')]:
        with pytest.raises(ClientError,match=message):create(s.api,'invalid',dict(source,**extra))
        with pytest.raises(ClientError,match=message):s.api.update_function_code(FunctionName='app',**source,**extra)
    with pytest.raises(ClientError,match='Specify exactly one deployment source'):
        s.api.publish_layer_version(LayerName='invalid',Content=dict(source,ZipFile=body))
    assert s.api.get_function_configuration(FunctionName='app')['RevisionId']==original['RevisionId']
    assert downloaded(s.api,'app')==body
    assert [f['FunctionName'] for f in s.api.list_functions()['Functions']]==['app']
    assert s.api.list_layers()['Layers']==[]
