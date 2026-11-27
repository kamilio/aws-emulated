import os
import re
import sqlite3

import pytest
import requests

from test_ssm import client
from test_apigatewayv2 import error

PREFIX = '/aws/service/ami-amazon-linux-latest/'
DEFAULT = PREFIX + 'al2023-ami-kernel-default-x86_64'
AMI = 'ami-0a202300000000001'


def start(emulator):
    return emulator(executable=os.environ.get('AWS_MOCK_SSM_BINARY'))


def listing(ssm, path, **kwargs):
    return [p for page in ssm.get_paginator('get_parameters_by_path').paginate(
        Path=path, PaginationConfig={'PageSize':2}, **kwargs) for p in page['Parameters']]


def test_public_reads_selectors_scope_restart_and_no_stored_values(emulator):
    process,endpoint,database = start(emulator)
    ssm = client(endpoint)
    before = ssm.get_parameter(Name=DEFAULT)['Parameter']
    assert before['Value'] == AMI and before['Version'] == 1 and before['Type'] == 'String'
    assert before['DataType'] == 'text' and before['Name'] == DEFAULT
    assert before['ARN'] == 'arn:aws:ssm:us-east-1::parameter' + DEFAULT
    assert 'Selector' not in before
    for name in [DEFAULT, before['ARN']]:
        assert ssm.get_parameter(Name=name,WithDecryption=True)['Parameter'] == before
        assert ssm.get_parameter(Name=name+':1')['Parameter'] == dict(before,Selector=':1')
        for selector in [':2',':stable',':']:
            error('ParameterVersionNotFound',ssm.get_parameter,Name=name+selector)
    for account,region,partition in [('test','eu-west-1','aws'),('111111111111','us-east-1','aws'),('test','cn-north-1','aws-cn'),('test','us-gov-west-1','aws-us-gov')]:
        other = client(endpoint,account=account,region=region)
        public = other.get_parameter(Name=DEFAULT)['Parameter']
        assert public == dict(before,ARN=f'arn:{partition}:ssm:{region}::parameter'+DEFAULT)
        assert other.get_parameter(Name=public['ARN'])['Parameter'] == public
    for arn in [before['ARN'].replace('us-east-1','eu-west-1'),before['ARN'].replace('::parameter',':000000000000:parameter'),'arn:aws:ssm:us-east-1::parameter/private']:
        error('ParameterNotFound',ssm.get_parameter,Name=arn)
    for name in [PREFIX+'unknown',DEFAULT.upper(),DEFAULT.replace('x86_64','arm64')]:
        error('ParameterNotFound',ssm.get_parameter,Name=name)
    assert ssm.describe_parameters()['Parameters'] == []
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM ssm_parameters').fetchone()[0] == 0
        assert db.execute('SELECT COUNT(*) FROM ssm_versions').fetchone()[0] == 0
    process.kill();process.wait(timeout=10);start(emulator)
    assert ssm.get_parameter(Name=DEFAULT)['Parameter'] == before


def test_public_batches_paths_filters_pages_and_readonly_operations(emulator):
    _,endpoint,database = start(emulator);ssm = client(endpoint)
    ssm.put_parameter(Name='/app/image',Type='String',Value='private')
    names = ['/app/image',DEFAULT,DEFAULT+':1',DEFAULT+':2',PREFIX+'unknown']
    batch = ssm.get_parameters(Names=names)
    assert [p['Name']+p.get('Selector','') for p in batch['Parameters']] == names[:3]
    assert batch['InvalidParameters'] == names[3:]
    published = listing(ssm,PREFIX)
    assert len(published) == 6 and len({p['Value'] for p in published}) == 4
    assert [p['Name'] for p in published] == sorted(p['Name'] for p in published)
    assert all(re.fullmatch(r'ami-[0-9a-f]{17}',p['Value']) for p in published)
    for p in published:
        assert ssm.get_parameter(Name=p['Name'])['Parameter'] == p
    assert listing(ssm,'/aws/service',Recursive=True) == published
    assert listing(ssm,'/aws',Recursive=True) == published
    assert listing(ssm,'/aws/service') == []
    assert listing(ssm,PREFIX.rstrip('/')+'x',Recursive=True) == []
    assert listing(ssm,PREFIX,ParameterFilters=[{'Key':'Type','Values':['String']}]) == published
    for key,value in [('Type','SecureString'),('Label','stable'),('KeyId','alias/aws/ssm')]:
        assert listing(ssm,PREFIX,ParameterFilters=[{'Key':key,'Values':[value]}]) == []
    token = ssm.get_parameters_by_path(Path=PREFIX,MaxResults=1)['NextToken']
    error('InvalidNextToken',ssm.get_parameters_by_path,Path='/app',NextToken=token)
    error('InvalidNextToken',client(endpoint,account='111111111111').get_parameters_by_path,Path=PREFIX,NextToken=token)
    error('ValidationException',ssm.put_parameter,Name=DEFAULT,Type='String',Value='overwrite',Overwrite=True)
    for operation,kwargs in [(ssm.delete_parameter,{}),(ssm.get_parameter_history,{}),(ssm.label_parameter_version,{'Labels':['stable']}),(ssm.unlabel_parameter_version,{'ParameterVersion':1,'Labels':['stable']})]:
        error('ParameterNotFound',operation,Name=DEFAULT,**kwargs)
    for operation,kwargs in [(ssm.add_tags_to_resource,{'Tags':[{'Key':'a','Value':'b'}]}),(ssm.remove_tags_from_resource,{'TagKeys':['a']}),(ssm.list_tags_for_resource,{})]:
        error('ParameterNotFound',operation,ResourceType='Parameter',ResourceId=DEFAULT,**kwargs)
    result = ssm.delete_parameters(Names=[DEFAULT,'/app/image'])
    assert result['DeletedParameters'] == ['/app/image'] and result['InvalidParameters'] == [DEFAULT]
    assert ssm.describe_parameters()['Parameters'] == []
    assert listing(ssm,PREFIX) == published
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM ssm_parameters').fetchone()[0] == 0


def test_public_catalog_survives_service_removal_and_preserves_private_values(emulator):
    binary = os.environ.get('AWS_MOCK_S3_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_S3_BINARY to check module isolation')
    process,endpoint,database = start(emulator);ssm = client(endpoint)
    ssm.put_parameter(Name='/app/image',Type='String',Value='ordinary')
    public = ssm.get_parameter(Name=DEFAULT)['Parameter']
    process.kill();process.wait(timeout=10)
    process,_,_ = emulator(executable=binary)
    assert set(requests.get(endpoint+'/health',timeout=5).json()['services']) == {'s3'}
    error('NotImplemented',ssm.get_parameter,Name=DEFAULT)
    process.kill();process.wait(timeout=10);start(emulator)
    assert ssm.get_parameter(Name=DEFAULT)['Parameter'] == public
    assert ssm.get_parameter(Name='/app/image')['Parameter']['Value'] == 'ordinary'
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM ssm_parameters').fetchone()[0] == 1
