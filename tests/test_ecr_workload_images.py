"""Independent workloads resolve immutable images and read only scoped image bytes."""
import base64
import json

import pytest
import requests

from test_discovered_logs import services
from test_ecr import client, upload, MEDIA, INDEX, sha


def rpc(endpoint,action,data,account='000000000000',region='us-east-1'):
    return requests.post(endpoint,json=data,headers={'x-amz-target':'AwsEmulatedEcr.'+action,'authorization':f'AWS4-HMAC-SHA256 Credential={account}/19700101/{region}/ecr/aws4_request, SignedHeaders=host, Signature=local'},timeout=10)


def image(ecr,repo,content=b'layer',architecture='amd64',tag='latest'):
    blob=upload(ecr,repo,content)
    config=json.dumps({'os':'linux','architecture':architecture,'rootfs':{'type':'layers','diff_ids':[blob]},'config':{}}).encode()
    config_digest=upload(ecr,repo,config)
    manifest=json.dumps({'schemaVersion':2,'mediaType':MEDIA,'config':{'mediaType':'application/vnd.oci.image.config.v1+json','digest':config_digest,'size':len(config)},'layers':[{'mediaType':'application/vnd.oci.image.layer.v1.tar','digest':blob,'size':len(content)}]})
    ecr.put_image(repositoryName=repo,imageManifest=manifest,imageTag=tag)
    return sha(manifest.encode()),blob,manifest


@pytest.mark.parametrize('account,region',[('000000000000','us-east-1'),('111122223333','cn-north-1'),('111122223333','us-gov-west-1')])
def test_chunked_reads_scope_restart_and_repository_replacement(services,account,region):
    process,endpoint,_=services('ecr');api=client(endpoint,region,key=account)
    repo=api.create_repository(repositoryName='workload')['repository'];data=b'a'*(1024*1024)+b'final-chunk'
    digest,blob,_=image(api,'workload',data)
    def call(action,data):
        response=rpc(endpoint,action,data,account,region);assert response.status_code==200,response.text;return response.json()
    resolved=call('ResolveImage',{'ImageUri':repo['repositoryUri']+':latest','Architecture':'amd64'})
    assert resolved['Digest']==resolved['SourceDigest']==digest and resolved['RepositoryArn']==repo['repositoryArn'] and resolved['Owner']=='ecr'
    assert call('ValidateImage',resolved)=={}
    chunk=dict(resolved,LayerDigest=blob,Offset=0)
    assert base64.b64decode(call('ReadImageChunk',chunk)['Data'])==data[:1024*1024]
    assert base64.b64decode(call('ReadImageChunk',dict(chunk,Offset=1024*1024))['Data'])==data[1024*1024:]
    process.kill();process.wait(timeout=10);services('ecr')
    assert call('ValidateImage',resolved)=={}
    for other_account,other_region in [('999999999999',region),(account,'eu-west-1')]:
        assert rpc(endpoint,'ValidateImage',resolved,other_account,other_region).status_code==400
        assert rpc(endpoint,'ReadImageChunk',chunk,other_account,other_region).status_code==400
    unrelated=upload(api,'workload',b'not-in-image')
    for invalid in [dict(chunk,Offset=-1),dict(chunk,Offset=len(data)),dict(chunk,Offset=1),dict(chunk,LayerDigest=unrelated),dict(chunk,Repository=resolved['Repository']+1)]:
        assert rpc(endpoint,'ReadImageChunk',invalid,account,region).status_code==400
    assert rpc(endpoint,'ResolveImage',{'ImageUri':repo['repositoryUri'].replace(account,'999999999999')+':latest','Architecture':'amd64'},account,region).status_code==400
    api.delete_repository(repositoryName='workload',force=True);api.create_repository(repositoryName='workload');image(api,'workload',data)
    assert rpc(endpoint,'ValidateImage',resolved,account,region).status_code==400
    assert rpc(endpoint,'ReadImageChunk',chunk,account,region).status_code==400


def test_index_resolution_pins_platform_and_tag_moves_do_not_change_reads(services):
    _,endpoint,_=services('ecr');api=client(endpoint);repo=api.create_repository(repositoryName='workload')['repository']
    amd,blob,manifest=image(api,'workload',tag='amd')
    arm,_,arm_manifest=image(api,'workload',b'arm-layer',architecture='arm64',tag='arm')
    index=json.dumps({'schemaVersion':2,'mediaType':INDEX,'manifests':[{'mediaType':MEDIA,'digest':d,'size':len(m),'platform':{'os':'linux','architecture':arch}} for d,m,arch in [(amd,manifest,'amd64'),(arm,arm_manifest,'arm64')]]})
    api.put_image(repositoryName='workload',imageManifest=index,imageTag='multi')
    uri='000000000000.dkr.ecr.us-east-1.amazonaws.com/workload:multi'
    selected=[]
    for arch,digest in [('amd64',amd),('arm64',arm)]:
        result=rpc(endpoint,'ResolveImage',{'ImageUri':uri,'Architecture':arch});assert result.status_code==200,result.text
        resolved=result.json();selected.append(resolved)
        assert resolved['Digest']==digest and resolved['SourceDigest']==sha(index.encode()) and resolved['Architecture']==arch
    image(api,'workload',b'new-tag',tag='multi')
    assert all(rpc(endpoint,'ValidateImage',v).status_code==200 for v in selected)
    assert base64.b64decode(rpc(endpoint,'ReadImageChunk',dict(selected[0],LayerDigest=blob,Offset=0)).json()['Data'])==b'layer'
    api.batch_delete_image(repositoryName='workload',imageIds=[{'imageDigest':sha(index.encode())}])
    assert rpc(endpoint,'ValidateImage',selected[0]).status_code==400
