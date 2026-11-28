import json
import os
import sqlite3

import pytest
from botocore.exceptions import ClientError
from test_sts import client


def test_oidc_lifecycle_case_sensitive_paths_tags_pagination_and_restart(emulator):
    process, endpoint, _ = emulator()
    iam = client('iam', endpoint)
    first = iam.create_open_id_connect_provider(Url='https://issuer.example/Project', ClientIDList=['app', 'worker'], ThumbprintList=['a' * 40], Tags=[{'Key':'Stage','Value':'initial'}])['OpenIDConnectProviderArn']
    other = iam.create_open_id_connect_provider(Url='https://issuer.example/project')['OpenIDConnectProviderArn']
    assert first.endswith('oidc-provider/issuer.example/Project')
    assert first != other
    with pytest.raises(ClientError) as error:
        iam.create_open_id_connect_provider(Url='https://issuer.example/Project')
    assert error.value.response['Error']['Code'] == 'EntityAlreadyExists'
    for value in ('another', 'app'):
        iam.add_client_id_to_open_id_connect_provider(OpenIDConnectProviderArn=first, ClientID=value)
    for value in ('worker', 'missing'):
        iam.remove_client_id_from_open_id_connect_provider(OpenIDConnectProviderArn=first, ClientID=value)
    iam.update_open_id_connect_provider_thumbprint(OpenIDConnectProviderArn=first, ThumbprintList=['b' * 40, 'C' * 40])
    iam.tag_open_id_connect_provider(OpenIDConnectProviderArn=first, Tags=[{'Key':'Stage','Value':'updated'}, {'Key':'Owner','Value':'developer'}])
    pages = list(iam.get_paginator('list_open_id_connect_provider_tags').paginate(OpenIDConnectProviderArn=first, PaginationConfig={'PageSize':1}))
    assert len(pages) == 2
    assert [tag['Key'] for page in pages for tag in page['Tags']] == ['Owner','Stage']
    iam.untag_open_id_connect_provider(OpenIDConnectProviderArn=first, TagKeys=['Owner'])
    process.kill(); process.wait(timeout=10); emulator()
    data = iam.get_open_id_connect_provider(OpenIDConnectProviderArn=first)
    assert data['Url'] == 'issuer.example/Project'
    assert set(data['ClientIDList']) == {'app','another'}
    assert data['ThumbprintList'] == ['b'*40,'C'*40]
    assert data['Tags'] == [{'Key':'Stage','Value':'updated'}]
    assert {row['Arn'] for row in iam.list_open_id_connect_providers()['OpenIDConnectProviderList']} == {first,other}
    assert client('iam',endpoint,account='111222333444').list_open_id_connect_providers()['OpenIDConnectProviderList'] == []
    with pytest.raises(ClientError):
        client('iam',endpoint,account='111222333444').get_open_id_connect_provider(OpenIDConnectProviderArn=first)
    for arn in (first,other): iam.delete_open_id_connect_provider(OpenIDConnectProviderArn=arn)
    with pytest.raises(ClientError) as error: iam.get_open_id_connect_provider(OpenIDConnectProviderArn=first)
    assert error.value.response['Error']['Code'] == 'NoSuchEntity'


@pytest.mark.parametrize('url', ['http://issuer.example', 'https://user:pass@issuer.example', 'https://issuer.example:8443', 'https://issuer.example/path?key=value', 'https://issuer.example/#fragment', 'file:///issuer', 'https://issuer.example/white space'])
def test_oidc_invalid_url_does_not_create_a_provider(emulator,url):
    _, endpoint, _ = emulator()
    iam = client('iam', endpoint)
    with pytest.raises(ClientError): iam.create_open_id_connect_provider(Url=url)
    assert iam.list_open_id_connect_providers()['OpenIDConnectProviderList'] == []


def test_oidc_validation_atomicity_and_module_removal(emulator):
    process, endpoint, database = emulator()
    iam = client('iam',endpoint)
    arn = iam.create_open_id_connect_provider(Url='http://127.0.0.1:18080/identity', ClientIDList=['app'])['OpenIDConnectProviderArn']
    for args in ({'ThumbprintList':['x'*40]}, {'ThumbprintList':[]}, {'ThumbprintList':['a'*40]*6}):
        with pytest.raises(ClientError): iam.update_open_id_connect_provider_thumbprint(OpenIDConnectProviderArn=arn, **args)
    assert iam.get_open_id_connect_provider(OpenIDConnectProviderArn=arn)['ThumbprintList'] == []
    iam.tag_open_id_connect_provider(OpenIDConnectProviderArn=arn,Tags=[{'Key':str(i),'Value':'existing'} for i in range(50)])
    with pytest.raises(ClientError): iam.tag_open_id_connect_provider(OpenIDConnectProviderArn=arn,Tags=[{'Key':'0','Value':'changed'},{'Key':'extra','Value':'new'}])
    assert all(tag['Value']=='existing' for tag in iam.list_open_id_connect_provider_tags(OpenIDConnectProviderArn=arn)['Tags'])
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_oidc_update BEFORE UPDATE ON iam_oidc_providers BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    with pytest.raises(ClientError): iam.add_client_id_to_open_id_connect_provider(OpenIDConnectProviderArn=arn,ClientID='must-rollback')
    assert iam.get_open_id_connect_provider(OpenIDConnectProviderArn=arn)['ClientIDList'] == ['app']
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_oidc_update')
    if binary := os.environ.get('AWS_MOCK_S3_BINARY'):
        process.kill(); process.wait(timeout=10)
        reduced, _, _ = emulator(executable=binary)
        with sqlite3.connect(database) as db:
            assert json.loads(db.execute('SELECT document FROM iam_oidc_providers WHERE arn=?',[arn]).fetchone()[0])['ClientIDList'] == ['app']
        reduced.kill(); reduced.wait(timeout=10); emulator()
        assert iam.get_open_id_connect_provider(OpenIDConnectProviderArn=arn)['ClientIDList'] == ['app']


@pytest.mark.parametrize('url',['https://127.0.0.1:6443','http://127.0.0.1:18080/identity','https://[::1]:6443/identity'])
def test_local_oidc_url_preserves_scheme_for_terraform_import(emulator,url):
    process,endpoint,_=emulator();iam=client('iam',endpoint)
    arn=iam.create_open_id_connect_provider(Url=url,ClientIDList=['app'])['OpenIDConnectProviderArn']
    assert arn.endswith('oidc-provider/'+url.split('://',1)[1])
    process.kill();process.wait(timeout=10);emulator()
    assert iam.get_open_id_connect_provider(OpenIDConnectProviderArn=arn)['Url']==url
