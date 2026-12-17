import base64
import hashlib
import json
import os
import sqlite3

import boto3
import pytest
import requests
from botocore.config import Config
from botocore.exceptions import ClientError


MEDIA = 'application/vnd.oci.image.manifest.v1+json'
INDEX = 'application/vnd.oci.image.index.v1+json'


def client(endpoint, region='us-east-1', key='test', service='ecr'):
    return boto3.client(service, endpoint_url=endpoint, region_name=region,
                        aws_access_key_id=key, aws_secret_access_key='test',
                        config=Config(retries={'max_attempts': 0}))


def sha(data):
    return 'sha256:' + hashlib.sha256(data).hexdigest()


def auth(ecr):
    token = ecr.get_authorization_token()['authorizationData'][0]['authorizationToken']
    return {'Authorization': 'Basic ' + token}


def upload(ecr, name, data):
    uid = ecr.initiate_layer_upload(repositoryName=name)['uploadId']
    ecr.upload_layer_part(repositoryName=name, uploadId=uid, partFirstByte=0,
                          partLastByte=len(data)-1, layerPartBlob=data)
    ecr.complete_layer_upload(repositoryName=name, uploadId=uid, layerDigests=[sha(data)])
    return sha(data)


def manifest(ecr, name, data=b'{}'):
    digest = upload(ecr, name, data)
    return json.dumps({'schemaVersion': 2, 'mediaType': MEDIA,
                       'config': {'mediaType': 'application/vnd.oci.image.config.v1+json',
                                  'digest': digest, 'size': len(data)}, 'layers': []})


def fails(code, call, **kwargs):
    with pytest.raises(ClientError) as error:
        call(**kwargs)
    assert error.value.response['Error']['Code'] == code


def test_repositories_scopes_pagination_and_tags(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_ECR_BINARY"))
    ecr = client(endpoint)
    for name in ['a/repo', 'b-repo', 'c_repo']:
        repo = ecr.create_repository(repositoryName=name, tags=[{'Key': 'env', 'Value': 'dev'}])['repository']
        assert repo['repositoryUri'].endswith('/000000000000/us-east-1/' + name)
    arn = repo['repositoryArn']
    ecr.tag_resource(resourceArn=arn, tags=[{'Key': 'team', 'Value': 'local'}])
    ecr.untag_resource(resourceArn=arn, tagKeys=['env'])
    assert ecr.list_tags_for_resource(resourceArn=arn)['tags'] == [{'Key': 'team', 'Value': 'local'}]
    pages = list(ecr.get_paginator('describe_repositories').paginate(PaginationConfig={'PageSize': 1}))
    assert [p['repositories'][0]['repositoryName'] for p in pages] == ['a/repo', 'b-repo', 'c_repo']
    for other in [client(endpoint, 'eu-west-1'), client(endpoint, key='111111111111')]:
        assert other.describe_repositories()['repositories'] == []
        fails('InvalidParameterException', other.describe_repositories, nextToken=pages[0]['nextToken'])
    fails('RepositoryAlreadyExistsException', ecr.create_repository, repositoryName='a/repo')
    policy = json.dumps({'Version': '2012-10-17', 'Statement': [{'Effect': 'Allow', 'Principal': '*', 'Action': 'ecr:BatchGetImage'}]})
    ecr.set_repository_policy(repositoryName='a/repo', policyText=policy)
    assert json.loads(ecr.get_repository_policy(repositoryName='a/repo')['policyText']) == json.loads(policy)
    ecr.delete_repository_policy(repositoryName='a/repo')
    fails('RepositoryPolicyNotFoundException', ecr.get_repository_policy, repositoryName='a/repo')


def test_sdk_registry_interoperability_restart_and_ranges(emulator):
    _, endpoint, database = emulator(executable=os.environ.get("AWS_MOCK_ECR_BINARY"))
    ecr = client(endpoint)
    name = 'app/backend'
    uri = ecr.create_repository(repositoryName=name)['repository']['repositoryUri']
    path = endpoint + '/v2/' + uri.split('/', 1)[1]
    headers = auth(ecr)
    assert requests.get(endpoint+'/v2/').status_code == 401
    assert requests.get(endpoint+'/v2/', headers=headers).status_code == 200
    data = bytes(range(256)) * 9000
    digest = upload(ecr, name, data)
    url = path + '/blobs/' + digest
    assert requests.get(url, headers=headers).content == data
    assert requests.head(url, headers=headers).headers['Content-Length'] == str(len(data))
    for interval, expected in [('0-9', data[:10]), ('1048570-1048590', data[1048570:1048591]), ('-10', data[-10:]), ('-99999999', data), ('1048576-', data[1048576:])]:
        response = requests.get(url, headers={**headers, 'Range': 'bytes='+interval})
        assert response.status_code == 206, response.text
        assert response.content == expected
    assert requests.get(url, headers={**headers, 'Range': f'bytes={len(data)}-'}).status_code == 416
    assert requests.get(url, headers={**headers, 'If-None-Match': '"'+digest+'"'}).status_code == 304
    download = ecr.get_download_url_for_layer(repositoryName=name, layerDigest=digest)['downloadUrl']
    assert requests.get(download).content == data
    text = manifest(ecr, name)
    response = requests.put(path+'/manifests/latest', headers={**headers, 'Content-Type': MEDIA}, data=text)
    assert response.status_code == 201, response.text
    image = ecr.batch_get_image(repositoryName=name, imageIds=[{'imageTag': 'latest'}])['images'][0]
    assert image['imageManifest'] == text
    assert image['imageId']['imageDigest'] == sha(text.encode())
    assert requests.get(path+'/manifests/latest', headers={**headers, 'Accept': 'text/plain'}).status_code == 406
    assert requests.get(path+'/manifests/latest', headers={**headers, 'Accept': MEDIA+';q=0'}).status_code == 406
    assert requests.get(path+'/manifests/latest', headers={**headers, 'Accept': MEDIA}).status_code == 200
    emulator.stop()
    emulator(executable=os.environ.get("AWS_MOCK_ECR_BINARY"))
    assert requests.get(url, headers=headers).content == data
    assert requests.get(path+'/manifests/latest', headers=headers).text == text
    assert requests.get(download).content == data
    with sqlite3.connect(database) as db:
        db.execute('UPDATE ecr_authorizations SET expires=0')
        db.execute('UPDATE ecr_downloads SET expires=0')
    assert requests.get(url, headers=headers).status_code == 401
    assert requests.get(download).status_code == 403


def test_upload_recovery_mount_and_authorization_scope(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_ECR_BINARY"))
    ecr = client(endpoint)
    uri = ecr.create_repository(repositoryName='source')['repository']['repositoryUri']
    path = endpoint + '/v2/' + uri.split('/', 1)[1]
    headers = auth(ecr)
    start = requests.post(path+'/blobs/uploads/', headers=headers)
    assert start.status_code == 202, start.text
    assert start.headers['Range'] == '0-0'
    url = endpoint + start.headers['Location']
    assert requests.patch(url, data=b'abc', headers={**headers, 'Content-Range': '0-2'}).status_code == 202
    assert requests.patch(url, data=b'bad', headers={**headers, 'Content-Range': '0-2'}).status_code == 416
    assert requests.put(url, params={'digest': sha(b'wrong')}, headers=headers).status_code == 400
    emulator.stop()
    emulator(executable=os.environ.get("AWS_MOCK_ECR_BINARY"))
    assert requests.get(url, headers=headers).headers['Range'] == '0-2'
    final = requests.put(url, params={'digest': sha(b'abcdef')}, data=b'def', headers={**headers, 'Content-Range': '3-5'})
    assert final.status_code == 201, final.text
    assert requests.get(url, headers=headers).status_code == 404
    other = client(endpoint, region='eu-west-1')
    assert requests.get(path+'/blobs/'+sha(b'abcdef'), headers=auth(other)).status_code == 403
    target_uri = ecr.create_repository(repositoryName='target')['repository']['repositoryUri']
    target = endpoint+'/v2/'+target_uri.split('/',1)[1]
    ecr.put_account_setting(name='BLOB_MOUNTING', value='ENABLED')
    mounted = requests.post(target+'/blobs/uploads/', headers=headers, params={'mount': sha(b'abcdef'), 'from': uri.split('/',1)[1]})
    assert mounted.status_code == 201, mounted.text
    ecr.delete_repository(repositoryName='source')
    assert requests.get(target+'/blobs/'+sha(b'abcdef'), headers=headers).content == b'abcdef'
    uid = ecr.initiate_layer_upload(repositoryName='target')['uploadId']
    fails('InvalidLayerPartException', ecr.upload_layer_part, repositoryName='target', uploadId=uid, partFirstByte=1, partLastByte=3, layerPartBlob=b'abc')
    ecr.upload_layer_part(repositoryName='target', uploadId=uid, partFirstByte=0, partLastByte=2, layerPartBlob=b'abc')
    fails('InvalidLayerException', ecr.complete_layer_upload, repositoryName='target', uploadId=uid, layerDigests=[sha(b'wrong')])
    ecr.complete_layer_upload(repositoryName='target', uploadId=uid, layerDigests=[sha(b'abc')])


def test_images_indexes_immutable_tags_and_delete(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_ECR_BINARY"))
    ecr = client(endpoint)
    name = 'images'
    uri = ecr.create_repository(repositoryName=name, imageTagMutability='IMMUTABLE_WITH_EXCLUSION', imageTagMutabilityExclusionFilters=[{'filterType': 'WILDCARD', 'filter': 'dev-*'}])['repository']['repositoryUri']
    text = manifest(ecr, name)
    digest = sha(text.encode())
    for tag in ['release', 'dev-main', 'v1']:
        ecr.put_image(repositoryName=name, imageManifest=text, imageTag=tag)
    pages = list(ecr.get_paginator('list_images').paginate(repositoryName=name, PaginationConfig={'PageSize': 1}))
    assert len(pages) == 3
    assert all(len(p['imageIds']) == 1 for p in pages)
    changed = manifest(ecr, name, b'{"changed":true}')
    fails('ImageTagAlreadyExistsException', ecr.put_image, repositoryName=name, imageManifest=changed, imageTag='release')
    ecr.put_image(repositoryName=name, imageManifest=changed, imageTag='dev-main')
    index = json.dumps({'schemaVersion': 2, 'mediaType': INDEX, 'manifests': [{'digest': digest, 'size': len(text.encode()), 'mediaType': MEDIA, 'platform': {'architecture': 'amd64', 'os': 'linux'}}]})
    ecr.put_image(repositoryName=name, imageManifest=index, imageTag='multi')
    result = ecr.batch_delete_image(repositoryName=name, imageIds=[{'imageDigest': digest}])
    assert result['failures'][0]['failureCode'] == 'ImageReferencedByManifestList'
    fails('RepositoryNotEmptyException', ecr.delete_repository, repositoryName=name)
    ecr.batch_delete_image(repositoryName=name, imageIds=[{'imageTag': 'multi'}])
    assert not ecr.batch_delete_image(repositoryName=name, imageIds=[{'imageTag': 'release'}])['failures']
    assert ecr.batch_get_image(repositoryName=name, imageIds=[{'imageTag': 'v1'}])['images']
    assert not ecr.batch_delete_image(repositoryName=name, imageIds=[{'imageTag': 'v1'}])['failures']
    assert not ecr.batch_get_image(repositoryName=name, imageIds=[{'imageDigest': digest}])['images']
    ecr.delete_repository(repositoryName=name, force=True)
    assert requests.get(endpoint+'/v2/'+uri.split('/',1)[1]+'/tags/list', headers=auth(ecr)).status_code == 404


@pytest.mark.skipif(bool(os.environ.get("AWS_MOCK_ECR_BINARY")), reason="Requires S3 as well as ECR")
def test_signed_s3_v2_bucket_is_not_intercepted(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_ECR_BINARY"))
    s3 = client(endpoint, service='s3')
    fails('InvalidBucketName', s3.create_bucket, Bucket='v2')
    key = '000000000000/us-east-1/repo/manifests/latest'
    fails('InvalidBucketName', s3.get_object, Bucket='v2', Key=key)
    url = s3.generate_presigned_url('get_object', Params={'Bucket': 'v2', 'Key': key})
    response = requests.get(url)
    assert response.status_code == 400
    assert '<Code>InvalidBucketName</Code>' in response.text


def test_registry_pagination_missing_references_and_untagged_images(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_ECR_BINARY'))
    ecr = client(endpoint)
    for name in ['first', 'second', 'third']:
        uri = ecr.create_repository(repositoryName=name)['repository']['repositoryUri']
    headers = auth(ecr)
    url = endpoint+'/v2/_catalog?n=1'
    names = []
    while url:
        response = requests.get(url, headers=headers)
        assert response.status_code == 200
        names += response.json()['repositories']
        url = endpoint+response.links['next']['url'] if 'next' in response.links else None
    assert [n.rsplit('/',1)[1] for n in names] == ['first','second','third']
    text = manifest(ecr, 'third')
    for tag in ['alpha','beta','gamma']:
        ecr.put_image(repositoryName='third', imageManifest=text, imageTag=tag)
    path = endpoint+'/v2/'+uri.split('/',1)[1]
    response = requests.get(path+'/tags/list?n=2', headers=headers)
    assert response.json()['tags'] == ['alpha','beta']
    assert requests.get(endpoint+response.links['next']['url'], headers=headers).json()['tags'] == ['gamma']
    assert requests.get(path+'/tags/list?n=0', headers=headers).status_code == 400
    changed = manifest(ecr, 'third', b'{"version":2}')
    for tag in ['alpha','beta','gamma']:
        ecr.put_image(repositoryName='third', imageManifest=changed, imageTag=tag)
    assert ecr.list_images(repositoryName='third', filter={'tagStatus':'UNTAGGED'})['imageIds'] == [{'imageDigest':sha(text.encode())}]
    missing = json.loads(text)
    missing['config']['digest'] = sha(b'missing')
    fails('LayersNotFoundException', ecr.put_image, repositoryName='third', imageManifest=json.dumps(missing), imageTag='missing')
    missing = {'schemaVersion':2, 'mediaType':INDEX, 'manifests':[{'digest':sha(b'missing'), 'size':1}]}
    fails('ReferencedImagesNotFoundException', ecr.put_image, repositoryName='third', imageManifest=json.dumps(missing), imageTag='missing')
    assert len(ecr.describe_images(repositoryName='third')['imageDetails']) == 2


def test_interrupted_upload_resumes_received_bytes(emulator):
    import socket
    import time
    from urllib.parse import urlsplit
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_ECR_BINARY'))
    ecr = client(endpoint)
    uri = ecr.create_repository(repositoryName='interrupted')['repository']['repositoryUri']
    headers = auth(ecr)
    start = requests.post(endpoint+'/v2/'+uri.split('/',1)[1]+'/blobs/uploads/', headers=headers)
    location = start.headers['Location']
    address = urlsplit(endpoint)
    data = b'partial upload' * 10000
    with socket.create_connection((address.hostname, address.port)) as sock:
        request = f'PATCH {location} HTTP/1.1\r\nHost: {address.netloc}\r\nAuthorization: {headers["Authorization"]}\r\nContent-Length: {len(data)*2}\r\n\r\n'.encode()
        sock.sendall(request+data)
        # Observe bytes committed before deliberately closing the incomplete HTTP body.
        deadline = time.monotonic()+10
        while time.monotonic()<deadline:
            response = requests.get(endpoint+location, headers=headers)
            if response.headers['Range'] == f'0-{len(data)-1}': break
            time.sleep(.02)
        else: raise AssertionError(response.headers)
    response = requests.put(endpoint+location, headers=headers, params={'digest':sha(data+b'resumed')}, data=b'resumed')
    assert response.status_code == 201, response.text
    assert requests.get(endpoint+response.headers['Location'], headers=headers).content == data+b'resumed'


def test_streaming_layer_exceeds_normal_api_body_limit(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_ECR_BINARY'))
    ecr = client(endpoint)
    uri = ecr.create_repository(repositoryName='large')['repository']['repositoryUri']
    path = endpoint+'/v2/'+uri.split('/',1)[1]
    headers = auth(ecr)
    chunk = b'x' * (1024*1024)
    hasher = hashlib.sha256()
    for _ in range(129): hasher.update(chunk)
    digest = 'sha256:'+hasher.hexdigest()
    response = requests.post(path+'/blobs/uploads/', headers=headers, params={'digest':digest},
                             data=(chunk for _ in range(129)), timeout=60)
    assert response.status_code == 201, response.text
    hasher = hashlib.sha256()
    with requests.get(endpoint+response.headers['Location'], headers=headers, stream=True, timeout=60) as response:
        assert response.status_code == 200
        assert int(response.headers['Content-Length']) == 129*len(chunk)
        for chunk in response.iter_content(1024*1024): hasher.update(chunk)
    assert 'sha256:'+hasher.hexdigest() == digest


def test_mutability_changes_apply_to_inflight_manifest(emulator):
    import http.client
    import time
    from urllib.parse import urlsplit
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_ECR_BINARY'))
    ecr = client(endpoint)
    uri = ecr.create_repository(repositoryName='concurrent')['repository']['repositoryUri']
    original = manifest(ecr, 'concurrent')
    ecr.put_image(repositoryName='concurrent', imageManifest=original, imageTag='release')
    replacement = manifest(ecr, 'concurrent', b'{"replacement":true}')
    headers = auth(ecr)
    address = urlsplit(endpoint)
    conn = http.client.HTTPConnection(address.hostname, address.port, timeout=10)
    try:
        conn.putrequest('PUT', '/v2/'+uri.split('/',1)[1]+'/manifests/release')
        conn.putheader('Authorization', headers['Authorization'])
        conn.putheader('Content-Type', MEDIA)
        conn.putheader('Content-Length', str(len(replacement)))
        conn.endheaders()
        conn.send(replacement[:10].encode())
        time.sleep(.1)
        ecr.put_image_tag_mutability(repositoryName='concurrent', imageTagMutability='IMMUTABLE')
        conn.send(replacement[10:].encode())
        response = conn.getresponse()
        assert response.status == 403, response.read()
    finally:
        conn.close()
    assert ecr.batch_get_image(repositoryName='concurrent', imageIds=[{'imageTag':'release'}])['images'][0]['imageManifest'] == original
