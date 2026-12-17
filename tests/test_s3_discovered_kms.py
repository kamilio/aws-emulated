"""S3 objects use KMS-owned data keys across independent processes and restarts."""
import base64
import json
import os
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace

import pytest
import requests
from botocore.exceptions import ClientError
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from test_discovered_logs import services
from test_lambda_s3 import client
from test_service_discovery import publish
from test_scheduler import execute, records
import test_s3_kms as combined


@pytest.fixture
def independent(services,emulator,tmp_path):
    kp,ke,kd=services('kms');kms=client(ke,'kms');key=kms.create_key()['KeyMetadata']
    binary=os.environ.get('AWS_MOCK_S3_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_S3_BINARY to standalone S3')
    sp,se,sd=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=binary)
    services.endpoints['s3']=se;publish(tmp_path,services.endpoints)
    api=client(se,'s3');bucket='encrypted-application-data';api.create_bucket(Bucket=bucket)
    api.put_bucket_encryption(Bucket=bucket,ServerSideEncryptionConfiguration={'Rules':[{'ApplyServerSideEncryptionByDefault':{'SSEAlgorithm':'aws:kms','KMSMasterKeyID':key['Arn']},'BucketKeyEnabled':True}]})
    def restart(executable=None,discovery=True):
        if s.process.poll() is None:s.process.terminate();s.process.wait(timeout=20)
        args=['--service-endpoints',str(tmp_path/'endpoints.json')] if discovery else ['--endpoint',se]
        s.process,_,_=emulator(*args,executable=executable or binary)
        return s.process,se,sd
    def restart_kms():
        if s.kms_process.poll() is None:s.kms_process.terminate();s.kms_process.wait(timeout=20)
        s.kms_process,_,_=services('kms')
    s=SimpleNamespace(api=api,kms=kms,key=key,bucket=bucket,process=sp,kms_process=kp,database=sd,kms_database=kd,root=tmp_path,kms_endpoint=ke,endpoint=se,restart=restart,restart_kms=restart_kms)
    s.encrypted=(api,kms,key,bucket,sp,sd)
    yield s


@pytest.mark.parametrize('case',[
    'default_kms_encryption_versions_sizes_and_key_states',
    'copy_reencrypts_and_alias_updates_preserve_old_objects',
    'invalid_encryption_requests_preserve_existing_data',
    'multipart_copy_reencrypts_with_destination_key',
    'annotations_inherit_parent_key_and_copy_uses_destination_encryption',
])
def test_existing_object_contracts_with_independent_keys(independent,case):
    getattr(combined,'test_'+case)(independent.encrypted)
    assert not records(independent.database,"SELECT name FROM sqlite_master WHERE name LIKE 'kms_%'")


def test_multipart_crash_and_key_disable(independent):
    combined.test_encrypted_multipart_and_keys_survive_crash(independent.encrypted,independent.restart)


def test_managed_keys_and_multipart_context(independent):
    combined.test_managed_bucket_default_and_multipart_context_survive_restart(independent.encrypted,independent.restart)


def test_envelope_authentication_rotation_and_empty_objects(independent):
    s=independent;context={'application':'local development'}
    encoded=base64.b64encode(json.dumps(context).encode()).decode()
    for name,body in [('data',b'private bytes'),('empty',b'')]:
        s.api.put_object(Bucket=s.bucket,Key=name,Body=body,ServerSideEncryption='aws:kms',SSEKMSEncryptionContext=encoded,BucketKeyEnabled=False)
        stored=records(s.database,'SELECT body FROM s3_objects WHERE key=?',(name,))[0][0]
        assert stored.startswith(b'S3K1') and (not body or body not in stored)
        size=int.from_bytes(stored[4:8],'big');wrapped=stored[8:8+size]
        aad_context=dict(context,**{'aws:s3:arn':f'arn:aws:s3:::{s.bucket}/{name}'})
        data_key=s.kms.decrypt(CiphertextBlob=wrapped,EncryptionContext=aad_context)['Plaintext']
        aad=stored[:8+size]+json.dumps(aad_context,separators=(',',':'),sort_keys=True).encode()
        assert AESGCM(data_key).decrypt(stored[8+size:20+size],stored[20+size:],aad)==body
        assert s.api.get_object(Bucket=s.bucket,Key=name)['Body'].read()==body
    s.kms.rotate_key_on_demand(KeyId=s.key['KeyId'])
    s.restart_kms();s.restart()
    assert s.api.get_object(Bucket=s.bucket,Key='data')['Body'].read()==b'private bytes'
    original=records(s.database,"SELECT body FROM s3_objects WHERE key='data'")[0][0]
    for changed in [b'bad!'+original[4:],original[:4]+(7000).to_bytes(4,'big')+original[8:],original[:-1]+bytes([original[-1]^1])]:
        execute(s.database,"UPDATE s3_objects SET body=? WHERE key='data'",(changed,))
        with pytest.raises(ClientError,match='InvalidCiphertext'):s.api.get_object(Bucket=s.bucket,Key='data')
    execute(s.database,"UPDATE s3_objects SET body=? WHERE key='data'",(original,))
    assert s.api.get_object(Bucket=s.bucket,Key='data')['Body'].read()==b'private bytes'


def test_outages_keep_objects_uploads_and_owner_after_module_changes(independent):
    s=independent;s.api.put_object(Bucket=s.bucket,Key='data',Body=b'original')
    s.kms_process.kill();s.kms_process.wait(timeout=10)
    assert s.api.head_object(Bucket=s.bucket,Key='data')['ContentLength']==8
    for request in [lambda:s.api.get_object(Bucket=s.bucket,Key='data'),lambda:s.api.put_object(Bucket=s.bucket,Key='data',Body=b'changed')]:
        with pytest.raises(ClientError):request()
    s.api.put_object(Bucket=s.bucket,Key='plain',Body=b'plain',ServerSideEncryption='AES256')
    assert s.api.get_object(Bucket=s.bucket,Key='plain')['Body'].read()==b'plain'
    s.restart_kms();s.restart(executable=os.environ['AWS_MOCK_S3_KMS_FULL_BINARY'])
    assert s.api.get_object(Bucket=s.bucket,Key='data')['Body'].read()==b'original'
    s.api.put_object(Bucket=s.bucket,Key='data',Body=b'updated')
    assert records(s.database,'SELECT count(*) FROM kms_keys')[0][0]==0
    s.restart(discovery=False)
    with pytest.raises(ClientError):s.api.get_object(Bucket=s.bucket,Key='data')
    with pytest.raises(ClientError):s.api.put_object(Bucket=s.bucket,Key='data',Body=b'lost')
    s.restart();assert s.api.get_object(Bucket=s.bucket,Key='data')['Body'].read()==b'updated'


@contextmanager
def delayed_kms(s,services,action):
    entered,resume=threading.Event(),threading.Event();calls=[]
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def do_POST(self):
            body=self.rfile.read(int(self.headers['content-length']))
            target=self.headers.get('x-amz-target','');calls.append((target,body))
            response=requests.post(s.kms_endpoint,headers={k:v for k,v in self.headers.items() if k.lower()!='host'},data=body,timeout=20)
            if target.endswith(action) and not entered.is_set():entered.set();resume.wait(15)
            self.send_response(response.status_code);self.send_header('content-type','application/x-amz-json-1.1');self.send_header('content-length',str(len(response.content)));self.end_headers()
            try:self.wfile.write(response.content)
            except (BrokenPipeError,ConnectionResetError):pass
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler);thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    publish(s.root,dict(services.endpoints,kms=f'http://127.0.0.1:{server.server_port}'))
    try:yield entered,resume,calls
    finally:resume.set();server.shutdown();server.server_close();thread.join(timeout=5);publish(s.root,services.endpoints)


@pytest.mark.parametrize('change',['tags','encryption','recreate','checkpoint'])
def test_pending_write_rechecks_bucket_and_preserves_atomicity(independent,services,change):
    s=independent;s.api.put_object(Bucket=s.bucket,Key='data',Body=b'original')
    with delayed_kms(s,services,'GenerateDataKey') as (entered,resume,_):
        with ThreadPoolExecutor() as pool:
            future=pool.submit(s.api.put_object,Bucket=s.bucket,Key='data',Body=b'new');assert entered.wait(10)
            if change=='tags':s.api.put_bucket_tagging(Bucket=s.bucket,Tagging={'TagSet':[{'Key':'concurrent','Value':'retained'}]})
            elif change=='encryption':s.api.delete_bucket_encryption(Bucket=s.bucket)
            elif change=='recreate':
                s.api.delete_object(Bucket=s.bucket,Key='data');s.api.delete_bucket(Bucket=s.bucket);s.api.create_bucket(Bucket=s.bucket)
            else:execute(s.database,"CREATE TRIGGER fail_object BEFORE INSERT ON s3_objects BEGIN SELECT RAISE(ABORT,'object checkpoint failed'); END")
            resume.set()
            if change=='tags':future.result(timeout=20)
            else:
                with pytest.raises(ClientError):future.result(timeout=20)
    if change=='tags':assert s.api.get_bucket_tagging(Bucket=s.bucket)['TagSet']==[{'Key':'concurrent','Value':'retained'}]
    if change=='checkpoint':execute(s.database,'DROP TRIGGER fail_object')
    if change=='recreate':assert s.api.list_objects_v2(Bucket=s.bucket)['KeyCount']==0
    else:assert s.api.get_object(Bucket=s.bucket,Key='data')['Body'].read()==(b'new' if change=='tags' else b'original')


def test_read_rejects_replaced_ciphertext_without_holding_database(independent,services):
    s=independent;s.api.put_object(Bucket=s.bucket,Key='data',Body=b'original')
    with delayed_kms(s,services,'Decrypt') as (entered,resume,_):
        with ThreadPoolExecutor() as pool:
            future=pool.submit(s.api.get_object,Bucket=s.bucket,Key='data');assert entered.wait(10)
            s.api.put_object(Bucket=s.bucket,Key='data',Body=b'new')
            resume.set()
            with pytest.raises(ClientError,match='OperationAborted'):future.result(timeout=20)
    assert s.api.get_object(Bucket=s.bucket,Key='data')['Body'].read()==b'new'


def test_full_size_objects_only_exchange_small_keys(independent,services):
    s=independent;body=b'private-object-data'*(128*1024*1024//19)+b'x'*(128*1024*1024%19)
    assert len(body)==128*1024*1024
    with delayed_kms(s,services,'unused') as (_,_,calls):
        s.api.put_object(Bucket=s.bucket,Key='large',Body=body)
        assert s.api.get_object(Bucket=s.bucket,Key='large',Range='bytes=0-1023')['Body'].read()==body[:1024]
        assert s.api.get_object(Bucket=s.bucket,Key='large')['Body'].read()==body
    assert calls and max(len(request) for _,request in calls)<4096


@pytest.mark.parametrize('legacy_local',[False,True])
def test_legacy_bucket_key_owners_and_ciphertext_survive_upgrade(services,emulator,tmp_path,legacy_local):
    _,ke,_=services('kms');remote=client(ke,'kms');external=remote.create_key()['KeyMetadata']['Arn']
    old=os.environ['AWS_MOCK_S3_KMS_LEGACY_FULL_BINARY' if legacy_local else 'AWS_MOCK_S3_KMS_LEGACY_SOURCE_BINARY']
    current=os.environ['AWS_MOCK_S3_KMS_FULL_BINARY' if legacy_local else 'AWS_MOCK_S3_BINARY']
    process,endpoint,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=old)
    api=client(endpoint,'s3');api.create_bucket(Bucket='legacy')
    key=client(endpoint,'kms').create_key()['KeyMetadata']['Arn'] if legacy_local else external
    api.put_bucket_encryption(Bucket='legacy',ServerSideEncryptionConfiguration={'Rules':[{'ApplyServerSideEncryptionByDefault':{'SSEAlgorithm':'aws:kms','KMSMasterKeyID':key}}]})
    if legacy_local:
        api.put_object(Bucket='legacy',Key='old',Body=b'legacy ciphertext');saved=records(database,"SELECT body FROM s3_objects WHERE key='old'")[0][0]
        upload=api.create_multipart_upload(Bucket='legacy',Key='multipart')['UploadId'];part=api.upload_part(Bucket='legacy',Key='multipart',UploadId=upload,PartNumber=1,Body=b'legacy part')
    process.kill();process.wait(timeout=10);process,_,_=emulator(executable=current)
    config=json.loads(records(database,"SELECT configuration FROM s3_buckets WHERE name='legacy'")[0][0]);assert config['kms_source']==('local' if legacy_local else 'kms')
    api.put_object(Bucket='legacy',Key='new',Body=b'upgraded object');assert api.get_object(Bucket='legacy',Key='new')['Body'].read()==b'upgraded object'
    if legacy_local:
        assert records(database,"SELECT body FROM s3_objects WHERE key='old'")[0][0]==saved
        assert api.get_object(Bucket='legacy',Key='old')['Body'].read()==b'legacy ciphertext'
        api.complete_multipart_upload(Bucket='legacy',Key='multipart',UploadId=upload,MultipartUpload={'Parts':[{'PartNumber':1,'ETag':part['ETag']}]})
        assert api.get_object(Bucket='legacy',Key='multipart')['Body'].read()==b'legacy part'
        process.kill();process.wait(timeout=10);process,_,_=emulator(executable=os.environ['AWS_MOCK_S3_BINARY'])
        with pytest.raises(ClientError,match='NotImplemented'):api.get_object(Bucket='legacy',Key='old')
        process.kill();process.wait(timeout=10);emulator(executable=current)
        assert api.get_object(Bucket='legacy',Key='old')['Body'].read()==b'legacy ciphertext'


@pytest.mark.parametrize('change',['part','abort','checkpoint'])
def test_multipart_completion_rechecks_parts_and_commits_atomically(independent,services,change):
    s=independent;s.api.put_object(Bucket=s.bucket,Key='data',Body=b'original')
    upload=s.api.create_multipart_upload(Bucket=s.bucket,Key='data')['UploadId']
    part=s.api.upload_part(Bucket=s.bucket,Key='data',UploadId=upload,PartNumber=1,Body=b'part')
    with delayed_kms(s,services,'Decrypt') as (entered,resume,_):
        with ThreadPoolExecutor() as pool:
            future=pool.submit(s.api.complete_multipart_upload,Bucket=s.bucket,Key='data',UploadId=upload,MultipartUpload={'Parts':[{'PartNumber':1,'ETag':part['ETag']}]});assert entered.wait(10)
            if change=='part':s.api.upload_part(Bucket=s.bucket,Key='data',UploadId=upload,PartNumber=1,Body=b'changed')
            elif change=='abort':s.api.abort_multipart_upload(Bucket=s.bucket,Key='data',UploadId=upload)
            else:execute(s.database,"CREATE TRIGGER fail_completion BEFORE DELETE ON s3_uploads BEGIN SELECT RAISE(ABORT,'multipart checkpoint failed'); END")
            resume.set()
            with pytest.raises(ClientError):future.result(timeout=20)
    assert s.api.get_object(Bucket=s.bucket,Key='data')['Body'].read()==b'original'
    if change=='checkpoint':
        execute(s.database,'DROP TRIGGER fail_completion')
        s.api.complete_multipart_upload(Bucket=s.bucket,Key='data',UploadId=upload,MultipartUpload={'Parts':[{'PartNumber':1,'ETag':part['ETag']}]})
        assert s.api.get_object(Bucket=s.bucket,Key='data')['Body'].read()==b'part'


def test_scoped_keys_cors_and_conditional_writes(independent):
    s=independent;s.api.put_object(Bucket=s.bucket,Key='data',Body=b'original')
    s.api.put_bucket_cors(Bucket=s.bucket,CORSConfiguration={'CORSRules':[{'AllowedOrigins':['https://app.local'],'AllowedMethods':['GET','PUT']}]})
    s.kms.disable_key(KeyId=s.key['KeyId'])
    response=requests.get(s.endpoint+'/'+s.bucket+'/data',headers={'Origin':'https://app.local','Authorization':'AWS4-HMAC-SHA256 Credential=000000000000/19700101/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=local'},timeout=10)
    assert response.status_code==400 and response.headers['access-control-allow-origin']=='https://app.local'
    s.kms.enable_key(KeyId=s.key['KeyId'])
    for account,region in [('111111111111','us-east-1'),('000000000000','eu-west-1')]:
        foreign=client(s.kms_endpoint,'kms',account=account,region=region).create_key()['KeyMetadata']['Arn']
        with pytest.raises(ClientError):s.api.put_object(Bucket=s.bucket,Key='data',Body=b'foreign',ServerSideEncryption='aws:kms',SSEKMSKeyId=foreign)
    with pytest.raises(ClientError,match='PreconditionFailed'):s.api.put_object(Bucket=s.bucket,Key='data',Body=b'conditional',IfNoneMatch='*')
    assert s.api.get_object(Bucket=s.bucket,Key='data')['Body'].read()==b'original'


@pytest.mark.parametrize('combined_lambda',[False,True])
def test_lambda_snapshots_encrypted_functions_and_layers(independent,services,combined_lambda):
    from test_lambda import deployment
    from test_lambda_layers import archive
    from test_lambda_s3 import create
    from test_lambda_runtime import invoke
    from test_discovered_logs import until,events
    s=independent;_,le,_=services('logs');logs=client(le,'logs')
    if combined_lambda:
        s.restart(executable=os.environ['AWS_MOCK_S3_KMS_FULL_BINARY']);endpoint=s.endpoint
    else:_,endpoint,_=services('lambda')
    api=client(endpoint,'lambda')
    s.api.put_object(Bucket=s.bucket,Key='function.zip',Body=deployment('import shared\ndef handler(event,context):\n print("encrypted-package",flush=True)\n return shared.VALUE\n'))
    s.api.put_object(Bucket=s.bucket,Key='layer.zip',Body=archive({'python/shared.py':'VALUE="encrypted-layer"'}))
    layer=api.publish_layer_version(LayerName='encrypted',Content={'S3Bucket':s.bucket,'S3Key':'layer.zip'})
    create(api,'encrypted',{'S3Bucket':s.bucket,'S3Key':'function.zip'},Layers=[layer['LayerVersionArn']],Publish=True)
    s.kms.disable_key(KeyId=s.key['KeyId'])
    assert invoke(api,'encrypted')[1]=='encrypted-layer'
    until(lambda:any('encrypted-package' in e['message'] for e in events(logs,'/aws/lambda/encrypted')))
    with pytest.raises(ClientError):api.update_function_code(FunctionName='encrypted',S3Bucket=s.bucket,S3Key='function.zip')
    assert invoke(api,'encrypted',Qualifier='1')[1]=='encrypted-layer'


def test_firehose_delivers_real_bytes_through_encrypted_s3(independent,services):
    from test_firehose import create,objects
    from test_discovered_logs import until
    s=independent;_,endpoint,database=services('firehose');api=client(endpoint,'firehose')
    create(api,s.bucket,BufferingHints={'SizeInMBs':1,'IntervalInSeconds':0})
    s.kms.disable_key(KeyId=s.key['KeyId']);api.put_record(DeliveryStreamName='events',Record={'Data':b'encrypted stream output'})
    until(lambda:bool(records(database,'SELECT last_error FROM firehose_streams WHERE last_error IS NOT NULL')))
    assert s.api.list_objects_v2(Bucket=s.bucket)['KeyCount']==0
    s.kms.enable_key(KeyId=s.key['KeyId']);item,=objects(s.api,s.bucket)
    result=s.api.get_object(Bucket=s.bucket,Key=item['Key']);assert result['SSEKMSKeyId']==s.key['Arn'] and result['Body'].read()==b'encrypted stream output'
    until(lambda:records(database,'SELECT count(*) FROM firehose_records')[0][0]==0)
