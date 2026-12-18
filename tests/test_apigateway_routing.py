"""REST and HTTP API control paths never fall through to object storage."""
import boto3
import pytest
import requests
from botocore.config import Config
from botocore.exceptions import ClientError


def unsupported(call,**params):
    with pytest.raises(ClientError) as error:call(**params)
    assert error.value.response['Error']['Code']=='NotImplemented'


def test_gateway_account_unimplemented_paths_and_s3_collisions(emulator):
    _,endpoint,_=emulator()
    services=requests.get(endpoint+'/health',timeout=5).json()['services']
    options=dict(endpoint_url=endpoint,region_name='us-east-1',aws_access_key_id='test',aws_secret_access_key='test',config=Config(retries={'max_attempts':0}))
    rest=boto3.client('apigateway',**options);v2=boto3.client('apigatewayv2',**options);s3=boto3.client('s3',**options)
    for bucket in ['account','domainnames']:
        s3.create_bucket(Bucket=bucket)
        s3.put_object(Bucket=bucket,Key='fixture/basepathmappings/fixture',Body=b'preserved')
    rest_id='fixture';http_id='fixture'
    if 'apigateway' in services:
        account=rest.get_account()
        assert account['throttleSettings']=={'rateLimit':10000.0,'burstLimit':5000}
        assert 'UsagePlans' in account['features'] and 'cloudwatchRoleArn' not in account
        reduced=boto3.client('apigateway',**(options|{'region_name':'eu-south-1'})).get_account()
        assert reduced['throttleSettings']=={'rateLimit':2500.0,'burstLimit':1250}
        rest_id=rest.create_rest_api(name='existing')['id']
        with pytest.raises(rest.exceptions.BadRequestException):
            rest.update_account(patchOperations=[])
    else:
        unsupported(rest.get_account)
        unsupported(rest.update_account, patchOperations=[])
    if 'apigatewayv2' in services:
        http_id=v2.create_api(Name='existing',ProtocolType='HTTP')['ApiId']
        assert v2.get_api(ApiId=http_id)['Name']=='existing'
    else:unsupported(v2.get_apis)
    if 'apigatewayv2' in services:
        assert v2.get_domain_names()['Items'] == []
    else:
        unsupported(v2.get_domain_names)
    for call in [v2.get_domain_name, v2.update_domain_name, v2.delete_domain_name]:
        if 'apigatewayv2' in services:
            with pytest.raises(v2.exceptions.NotFoundException):
                call(DomainName=http_id)
        else:
            unsupported(call, DomainName=http_id)
    for call,params in [
        (rest.get_base_path_mappings,dict(domainName='fixture')),
        (rest.get_base_path_mapping,dict(domainName='fixture',basePath='fixture')),
        (rest.update_base_path_mapping,dict(domainName='fixture',basePath='fixture',patchOperations=[])),
        (rest.delete_base_path_mapping,dict(domainName=rest_id,basePath='fixture')),
        (rest.delete_domain_name,dict(domainName=rest_id)),
    ]:
        if 'apigateway' in services:
            with pytest.raises(rest.exceptions.NotFoundException):
                call(**params)
        else:
            unsupported(call, **params)
    for call,params in [
        (v2.list_portals,{}),(v2.get_portal,dict(PortalId='fixture')),
        (v2.update_portal,dict(PortalId='fixture')),
        (v2.delete_portal,dict(PortalId=http_id)),
        (v2.list_portal_products,{}),(v2.get_portal_product,dict(PortalProductId='fixture')),
        (v2.update_portal_product,dict(PortalProductId='fixture')),
    ]:unsupported(call,**params)
    if 'apigateway' in services:
        assert rest.get_rest_api(restApiId=rest_id)['name']=='existing'
        rest.delete_rest_api(restApiId=rest_id)
    if 'apigatewayv2' in services:
        assert v2.get_api(ApiId=http_id)['Name']=='existing'
        v2.delete_api(ApiId=http_id)
    for bucket in ['account','domainnames']:
        assert s3.get_object(Bucket=bucket,Key='fixture/basepathmappings/fixture')['Body'].read()==b'preserved'
        assert len(s3.list_objects_v2(Bucket=bucket)['Contents'])==1
        url=s3.generate_presigned_url('get_object',Params=dict(Bucket=bucket,Key='fixture/basepathmappings/fixture'))
        assert requests.get(url,timeout=5).content==b'preserved'
