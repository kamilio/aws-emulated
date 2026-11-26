import base64
import hashlib
import json
import os

import pytest
import requests
from botocore.exceptions import ClientError
from test_ecr import client, upload, MEDIA, INDEX, fails, sha
from test_lambda_runtime import deployment


def push(ecr, name, version=1, tag='latest', **overrides):
    config = {'architecture':'amd64','os':'linux','rootfs':{'type':'layers','diff_ids':[]},
              'config':{'Entrypoint':['/entrypoint'],'Cmd':['app.handler'],'Env':['VERSION='+str(version)]}}
    config.update(overrides)
    body = json.dumps(config).encode()
    digest = upload(ecr, name, body)
    text = json.dumps({'schemaVersion':2,'mediaType':MEDIA,'config':{'digest':digest,'size':len(body),'mediaType':'application/vnd.oci.image.config.v1+json'},'layers':[]})
    ecr.put_image(repositoryName=name,imageManifest=text,imageTag=tag)
    return sha(text.encode()), text


def create(api, uri, name='image', **options):
    return api.create_function(FunctionName=name,PackageType='Image',Code={'ImageUri':uri},Role='arn:aws:iam::000000000000:role/test',**options)


def start(emulator):
    return emulator(executable=os.environ.get('AWS_MOCK_LAMBDA_IMAGE_BINARY'))


def test_image_deployment_versions_updates_configuration_and_restart(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint,service='lambda'); ecr = client(endpoint)
    name='lambda/images'
    uri=ecr.create_repository(repositoryName=name)['repository']['repositoryUri']
    original,text=push(ecr,name)
    config=create(api,uri+':latest',Publish=True,ImageConfig={'Command':['other.handler'],'WorkingDirectory':'/var/task'})
    assert config['PackageType']=='Image' and 'Runtime' not in config and 'Handler' not in config
    assert config['Version']=='1'
    assert config['CodeSha256']==base64.b64encode(hashlib.sha256(text.encode()).digest()).decode()
    assert config['ImageConfigResponse']['ImageConfig']=={'Command':['other.handler'],'WorkingDirectory':'/var/task'}
    code=api.get_function(FunctionName='image')['Code']
    assert code=={'RepositoryType':'ECR','ImageUri':uri+':latest','ResolvedImageUri':uri+'@'+original}
    newer,_=push(ecr,name,version=2)
    assert api.get_function(FunctionName='image')['Code']['ResolvedImageUri']==uri+'@'+original
    api.update_function_code(FunctionName='image',ImageUri=uri+':latest',Publish=True)
    assert api.get_function(FunctionName='image')['Code']['ResolvedImageUri']==uri+'@'+newer
    assert api.get_function(FunctionName='image',Qualifier='1')['Code']['ResolvedImageUri']==uri+'@'+original
    api.update_function_configuration(FunctionName='image',ImageConfig={'EntryPoint':['/new','--flag'],'Command':['app.handler']},Environment={'Variables':{'MODE':'local'}})
    emulator.stop(); start(emulator)
    config=api.get_function_configuration(FunctionName='image')
    assert config['ImageConfigResponse']['ImageConfig']['EntryPoint']==['/new','--flag']
    assert api.get_function(FunctionName='image',Qualifier='2')['Configuration']['ImageConfigResponse']['ImageConfig']['Command']==['other.handler']
    foreign='000000000000.dkr.ecr.us-east-1.amazonaws.com/'+name+'@'+original
    create(api,foreign,name='aws-uri')
    assert api.get_function(FunctionName='aws-uri')['Code']['ResolvedImageUri']==foreign
    response=requests.get(endpoint+'/2015-03-31/functions/image/code')
    assert response.status_code==400
    api.delete_function(FunctionName='image')
    api.delete_function(FunctionName='aws-uri')


def test_image_validation_is_atomic_and_zip_contract_is_preserved(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint,service='lambda'); ecr=client(endpoint)
    uri=ecr.create_repository(repositoryName='validation')['repository']['repositoryUri']
    digest,text=push(ecr,'validation')
    for options in [{'Runtime':'python3.11'}, {'Handler':'app.handler'}, {'ImageConfig':{'WorkingDirectory':'relative'}}, {'ImageConfig':{'Command':['bad\0argument']}}, {'Architectures':['arm64']}]:
        with pytest.raises(ClientError): create(api,uri+':latest',**options)
    assert api.list_functions()['Functions']==[]
    for invalid_uri in [uri+':missing',uri.replace('/us-east-1/','/eu-west-1/')+':latest',uri.replace('/000000000000/','/111111111111/')+':latest','example.com/validation:latest']:
        fails('InvalidParameterValueException',create,api=api,uri=invalid_uri)
    push(ecr,'validation',tag='arm',architecture='arm64')
    fails('InvalidParameterValueException',create,api=api,uri=uri+':arm')
    push(ecr,'validation',tag='volumes',config={'Entrypoint':['/entrypoint'],'Cmd':['app.handler'],'Volumes':{'/data':{}}})
    fails('InvalidParameterValueException',create,api=api,uri=uri+':volumes')
    index=json.dumps({'schemaVersion':2,'mediaType':INDEX,'manifests':[{'digest':digest,'size':len(text),'mediaType':MEDIA}]})
    ecr.put_image(repositoryName='validation',imageManifest=index,imageTag='index')
    fails('InvalidParameterValueException',create,api=api,uri=uri+':index')
    original=create(api,uri+':latest')
    fails('InvalidParameterValueException',api.update_function_code,FunctionName='image',ZipFile=deployment())
    assert api.get_function_configuration(FunctionName='image')['RevisionId']==original['RevisionId']
    zip_config=api.create_function(FunctionName='zip',Runtime='python3.11',Handler='app.handler',Role='arn:aws:iam::000000000000:role/test',Code={'ZipFile':deployment()})
    fails('InvalidParameterValueException',api.update_function_code,FunctionName='zip',ImageUri=uri+':latest')
    fails('InvalidParameterValueException',api.update_function_configuration,FunctionName='zip',ImageConfig={'Command':['app.handler']})
    assert api.get_function_configuration(FunctionName='zip')['RevisionId']==zip_config['RevisionId']
    assert requests.get(api.get_function(FunctionName='zip')['Code']['Location']).content==deployment()
