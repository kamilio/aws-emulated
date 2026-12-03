"""Certificate owners retain CloudFront identities without importing other service state."""
import sqlite3

import pytest
import requests
from botocore.exceptions import ClientError

from test_acm import certificate, material
from test_discovered_logs import services
from test_iam_certificates import upload
from test_sns import client


def internal(endpoint,service,action,payload,account='000000000000',region='us-east-1'):
    return requests.post(endpoint,json=payload,headers={'x-amz-target':'AwsEmulated'+service.title()+'.'+action,'authorization':f'AWS4-HMAC-SHA256 Credential={account}/19700101/{region}/{service}/aws4_request, SignedHeaders=host, Signature=local'},timeout=10)


@pytest.mark.parametrize('service',['acm','iam'])
def test_cloudfront_certificate_references_scope_restart_rotation_and_release(services,service):
    process,endpoint,database=services(service);api=client(endpoint,service)
    pair=certificate();values=material(pair)
    if service=='acm':
        identifier=api.import_certificate(**values)['CertificateArn'];arn=identifier
        selected={'certificates':[identifier]};table='acm_elbv2_references'
        def delete():api.delete_certificate(CertificateArn=arn)
        conflict='ResourceInUseException'
    else:
        meta=upload(api,pair=pair,Path='/cloudfront/')['ServerCertificateMetadata'];identifier=meta['ServerCertificateId'];arn=meta['Arn']
        selected={'certificateIds':[identifier]};table='iam_listener_certificates';name='application'
        def delete():api.delete_server_certificate(ServerCertificateName=name)
        conflict='DeleteConflict'
    owner='arn:aws:cloudfront::000000000000:distribution/ETEST'
    payload={'owner':owner,'token':'a'*32,**selected}
    call=lambda action,p=payload,**kwargs:internal(endpoint,service,action,p,**kwargs)
    with sqlite3.connect(database) as db:db.execute(f"CREATE TRIGGER fail_reference BEFORE INSERT ON {table} BEGIN SELECT RAISE(FAIL,'reference checkpoint'); END")
    assert call('AcquireListenerCertificates').status_code==500
    with sqlite3.connect(database) as db:
        assert db.execute(f'SELECT count(*) FROM {table}').fetchone()==(0,)
        db.execute('DROP TRIGGER fail_reference')
    acquired=call('AcquireListenerCertificates');assert acquired.status_code==200,acquired.text
    assert acquired.json()['materials'][arn]['Certificate'].encode()==values['Certificate']
    with pytest.raises(ClientError,match=conflict):delete()
    assert call('AcquireListenerCertificates').json()==acquired.json()
    for account,region in [('111111111111','us-east-1'),('000000000000','eu-west-1'),('000000000000','cn-north-1')]:
        assert call('GetListenerCertificates',account=account,region=region).status_code==400
    assert call('AcquireListenerCertificates',{**payload,'owner':owner+'OTHER'}).status_code==400
    if service=='acm':
        assert api.describe_certificate(CertificateArn=arn)['Certificate']['InUseBy']==[owner]
        replacement=material(certificate('changed.local'));api.import_certificate(CertificateArn=arn,**replacement)
        assert call('GetListenerCertificates').json()['materials'][arn]['Certificate'].encode()==replacement['Certificate']
    else:
        api.update_server_certificate(ServerCertificateName=name,NewServerCertificateName='renamed',NewPath='/new/')
        name='renamed';current=api.get_server_certificate(ServerCertificateName=name)['ServerCertificate']['ServerCertificateMetadata']['Arn']
        upload(api,name='application',Path='/cloudfront/')
        found=call('GetListenerCertificates').json();assert found['names']=={identifier:current}
        assert found['materials'][current]['Certificate'].encode()==values['Certificate']
        assert 'PRIVATE KEY' not in call('GetListenerCertificateNames').text
    process.kill();process.wait(timeout=10);services(service)
    with pytest.raises(ClientError,match=conflict):delete()
    assert call('ReleaseListenerCertificates').status_code==200
    assert call('ReleaseListenerCertificates').status_code==200
    delete();assert call('AcquireListenerCertificates').status_code==400
    late={**payload,'token':'b'*32}
    assert call('ReleaseListenerCertificates',late).status_code==200
    assert call('AcquireListenerCertificates',late).status_code==400
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name LIKE 'cloudfront_%'").fetchall()


@pytest.mark.parametrize('service',['acm','iam'])
def test_cloudfront_owner_rejects_missing_wrong_kind_and_expired_identities(services,service):
    _,endpoint,database=services(service);api=client(endpoint,service)
    selected={'certificates':['arn:aws:acm:us-east-1:000000000000:certificate/missing']} if service=='acm' else {'certificateIds':['ASCAMISSING']}
    payload={'owner':'arn:aws:cloudfront::000000000000:distribution/ETEST','token':'a'*32,**selected}
    result=internal(endpoint,service,'AcquireListenerCertificates',payload)
    assert result.status_code==400,result.text
    wrong={'certificates':['arn:aws:iam::000000000000:server-certificate/application']} if service=='acm' else {'certificateIds':['arn:aws:acm:us-east-1:000000000000:certificate/example']}
    result=internal(endpoint,service,'AcquireListenerCertificates',{**payload,**wrong})
    assert result.status_code==400,result.text
    if service=='acm':
        arn=api.import_certificate(**material(certificate()))['CertificateArn'];selected={'certificates':[arn]}
        with sqlite3.connect(database) as db:db.execute("UPDATE acm_certificates SET document=json_set(document,'$.NotAfter',1) WHERE arn=?",(arn,))
    else:selected={'certificateIds':[upload(api,pair=certificate(expired=True))['ServerCertificateMetadata']['ServerCertificateId']]}
    result=internal(endpoint,service,'AcquireListenerCertificates',{**payload,**selected})
    assert result.status_code==400,result.text
    table='acm_elbv2_references' if service=='acm' else 'iam_listener_certificates'
    with sqlite3.connect(database) as db:assert db.execute(f'SELECT count(*) FROM {table}').fetchone()==(0,)
