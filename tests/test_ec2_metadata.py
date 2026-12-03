import io
import json
import os
import sqlite3
import time
import zipfile
from pathlib import Path
from urllib.parse import urlsplit

import pytest
import requests
from botocore.exceptions import ClientError
from test_instances import AMI, vm_tools, ec2_client
from test_sns import client
from test_discovered_logs import services

APP = '''import json, os, sys, urllib.request, urllib.error
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit, parse_qs
sys.path.insert(0,'/opt/aws-sdk')
import boto3
class Handler(BaseHTTPRequestHandler):
 def log_message(self,*args): pass
 def do_GET(self):
  try:
   query=parse_qs(urlsplit(self.path).query)
   if self.path.startswith('/sdk'):
    value=boto3.Session().client('sts',region_name='us-east-1',endpoint_url=ENDPOINT).get_caller_identity()
    value.pop('ResponseMetadata',None)
   elif self.path.startswith('/sync'):
    os.sync();value={'synced':True}
   elif self.path.startswith('/metadata'):
    headers=json.loads(query.get('headers',['{}'])[0])
    request=urllib.request.Request('http://169.254.169.254'+query.get('path',['/latest/meta-data/instance-id'])[0],headers=headers,method=query.get('method',['GET'])[0])
    try: response=urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request,timeout=5)
    except urllib.error.HTTPError as error: response=error
    value={'status':response.status,'headers':dict(response.headers),'body':response.read().decode()}
   else: value={'ready':True}
   body=json.dumps(value).encode();self.send_response(200)
  except Exception as error:
   body=json.dumps({'error':str(error),'type':type(error).__name__}).encode();self.send_response(500)
  self.send_header('Content-Type','application/json');self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)
ThreadingHTTPServer(('0.0.0.0',8080),Handler).serve_forever()
'''


def sdk_archive():
    import boto3, botocore, s3transfer, dateutil, jmespath, urllib3, six
    out=io.BytesIO()
    with zipfile.ZipFile(out,'w',zipfile.ZIP_DEFLATED) as archive:
        for module in [boto3,botocore,s3transfer,dateutil,jmespath,urllib3]:
            root=Path(module.__file__).parent
            for path in root.rglob('*'):
                if path.is_file() and '__pycache__' not in path.parts:
                    archive.write(path,str(Path(module.__name__)/path.relative_to(root)))
        archive.write(six.__file__,'six.py')
    return out.getvalue()


def profile(iam,name,service='ec2.amazonaws.com'):
    role=iam.create_role(RoleName=name,AssumeRolePolicyDocument=json.dumps({'Version':'2012-10-17','Statement':{'Effect':'Allow','Principal':{'Service':service},'Action':'sts:AssumeRole','Condition':{'StringEquals':{'aws:SourceAccount':'000000000000'},'ArnLike':{'aws:SourceArn':'arn:aws:ec2:us-east-1:000000000000:instance/*'}}}}))['Role']
    result=iam.create_instance_profile(InstanceProfileName=name)['InstanceProfile']
    iam.add_role_to_instance_profile(InstanceProfileName=name,RoleName=name)
    return result,role


def error(code,method,**kwargs):
    with pytest.raises(ClientError) as caught:method(**kwargs)
    assert caught.value.response['Error']['Code']==code,caught.value


@pytest.mark.parametrize('independent',[False,True],ids=['combined','independent'])
def test_guest_imdsv2_sdk_credentials_live_profiles_and_restart(emulator,vm_tools,services,tmp_path,independent):
    qemu,qemu_img,image=vm_tools
    binary=os.environ.get('AWS_MOCK_EC2_CREDENTIALS_BINARY') if independent else None
    if independent and not binary:pytest.skip('Set AWS_MOCK_EC2_CREDENTIALS_BINARY to cli,ec2')
    arguments=('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}')
    if independent:
        _,ie,_=services('iam');_,se,issuer_database=services('sts');_,s3e,_=services('s3')
        arguments+=('--service-endpoints',str(tmp_path/'endpoints.json'))
    process,endpoint,database=emulator(*arguments,executable=binary)
    if not independent:ie=se=s3e=endpoint;issuer_database=database
    ec2,iam,s3=ec2_client(endpoint),client(ie,'iam'),client(s3e,'s3')
    first,role=profile(iam,'first-instance-role');second,_=profile(iam,'second-instance-role')
    denied,_=profile(iam,'denied-instance-role',service='lambda.amazonaws.com')
    s3.create_bucket(Bucket='guest-sdk');s3.put_object(Bucket='guest-sdk',Key='sdk.zip',Body=sdk_archive())
    vpc=ec2.create_vpc(CidrBlock='10.93.0.0/16')['Vpc']['VpcId']
    subnet=ec2.create_subnet(VpcId=vpc,CidrBlock='10.93.0.0/24')['Subnet']['SubnetId']
    ec2.modify_subnet_attribute(SubnetId=subnet,MapPublicIpOnLaunch={'Value':True})
    group=ec2.create_security_group(GroupName='metadata-guest',Description='Guest test application',VpcId=vpc)['GroupId']
    ec2.authorize_security_group_ingress(GroupId=group,IpPermissions=[{'IpProtocol':'tcp','FromPort':8080,'ToPort':8080,'IpRanges':[{'CidrIp':'127.0.0.0/8'}]}])
    guest_endpoint='http://10.93.0.1:'+str(urlsplit(se).port)
    sdk_endpoint='http://10.93.0.1:'+str(urlsplit(s3e).port)
    application='ENDPOINT='+repr(guest_endpoint)+'\n'+APP
    script='''#!/bin/sh
set -eu
mkdir -p /opt/aws-sdk /srv/app
python3 - <<'INSTALL'
import io,zipfile,urllib.request
zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(SDK_URL).read())).extractall('/opt/aws-sdk')
INSTALL
cat > /srv/app/app.py <<'APPLICATION'
APPLICATION_SOURCE
APPLICATION
cat > /etc/systemd/system/app.service <<'UNIT'
[Unit]
After=network-online.target aws-emulated-imds.service
[Service]
ExecStart=/usr/bin/python3 /srv/app/app.py
StandardOutput=journal+console
StandardError=journal+console
Restart=always
[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable --now app.service
'''.replace('SDK_URL',repr(sdk_endpoint+'/guest-sdk/sdk.zip')).replace('APPLICATION_SOURCE',application)
    instance=ec2.run_instances(ImageId=AMI,MinCount=1,MaxCount=1,InstanceType='t3.micro',SubnetId=subnet,SecurityGroupIds=[group],UserData=script,IamInstanceProfile={'Arn':first['Arn']},MetadataOptions={'HttpTokens':'required','InstanceMetadataTags':'enabled'},TagSpecifications=[{'ResourceType':'instance','Tags':[{'Key':'Name','Value':'local-guest'},{'Key':'plus+tag','Value':'value'}]}])['Instances'][0]
    iid=instance['InstanceId'];base='http://'+instance['PublicIpAddress']+':8080'
    session=requests.Session();session.trust_env=False
    def ready():
        for _ in range(180):
            try:
                if session.get(base,timeout=2).status_code==200:return
            except requests.RequestException:pass
            time.sleep(1)
        raise AssertionError(ec2.get_console_output(InstanceId=iid))
    def metadata(path='/latest/meta-data/instance-id',method='GET',headers=None):
        response=session.get(base+'/metadata',params={'path':path,'method':method,'headers':json.dumps(headers or {})},timeout=10)
        assert response.status_code==200,response.text
        return response.json()
    def token(ttl='21600'):
        response=metadata('/latest/api/token','PUT',{'X-aws-ec2-metadata-token-ttl-seconds':ttl})
        assert response['status']==200,response
        return response['body']
    try:
        ready()
        assert instance['IamInstanceProfile']=={'Arn':first['Arn'],'Id':first['InstanceProfileId']}
        assert metadata()['status']==401
        for ttl in ['0','21601','invalid']:
            assert metadata('/latest/api/token','PUT',{'X-aws-ec2-metadata-token-ttl-seconds':ttl})['status']==400
        assert metadata('/latest/api/token','PUT',{'X-aws-ec2-metadata-token-ttl-seconds':'60','X-Forwarded-For':'spoofed'})['status']==403
        current=token();headers={'X-aws-ec2-metadata-token':current}
        assert metadata(headers=headers)['body']==iid
        assert metadata(headers={'X-aws-ec2-metadata-token':'invalid'})['status']==401
        short=token('1');time.sleep(1.2)
        assert metadata(headers={'X-aws-ec2-metadata-token':short})['status']==401
        identity=json.loads(metadata('/latest/dynamic/instance-identity/document',headers=headers)['body'])
        assert identity['instanceId']==iid and identity['accountId']=='000000000000'
        assert metadata('/latest/meta-data/tags/instance/Name',headers=headers)['body']=='local-guest'
        assert metadata('/latest/meta-data/tags/instance/plus%2Btag',headers=headers)['body']=='value'
        assert metadata('/latest/user-data',headers=headers)['body']==script
        role_path='/latest/meta-data/iam/security-credentials/'
        assert metadata(role_path,headers=headers)['body']=='first-instance-role'
        creds=json.loads(metadata(role_path+'first-instance-role',headers=headers)['body'])
        assert creds['Code']=='Success',creds
        identity=session.get(base+'/sdk',timeout=10).json()
        assert identity['Arn'].endswith('/first-instance-role/'+iid),identity
        assert identity['UserId']==role['RoleId']+':'+iid
        associations=ec2.describe_iam_instance_profile_associations(Filters=[{'Name':'instance-id','Values':[iid]}])['IamInstanceProfileAssociations']
        aid=associations[0]['AssociationId']
        error('IncorrectState',ec2.associate_iam_instance_profile,InstanceId=iid,IamInstanceProfile={'Name':'second-instance-role'})
        error('InvalidParameterValue',ec2.modify_instance_metadata_options,InstanceId=iid,HttpPutResponseHopLimit=65)
        error('InvalidParameterValue',ec2.create_tags,Resources=[iid],Tags=[{'Key':'bad/key','Value':'invalid'}])
        ec2.replace_iam_instance_profile_association(AssociationId=aid,IamInstanceProfile={'Name':'second-instance-role'})
        assert session.get(base+'/sdk',timeout=10).json()['Arn'].endswith('/second-instance-role/'+iid)
        ec2.replace_iam_instance_profile_association(AssociationId=aid,IamInstanceProfile={'Name':'denied-instance-role'})
        assert json.loads(metadata(role_path+'denied-instance-role',headers=headers)['body'])['Code']=='AssumeRoleUnauthorizedAccess'
        ec2.replace_iam_instance_profile_association(AssociationId=aid,IamInstanceProfile={'Arn':first['Arn']})
        ec2.modify_instance_metadata_options(InstanceId=iid,HttpEndpoint='disabled')
        assert metadata(headers=headers)['status']==403
        ec2.modify_instance_metadata_options(InstanceId=iid,HttpEndpoint='enabled',HttpTokens='optional',HttpPutResponseHopLimit=2)
        assert metadata()['body']==iid
        assert session.get(base+'/sync',timeout=10).json()['synced']
        process.kill();process.wait(timeout=10);emulator(executable=binary);ready()
        assert session.get(base+'/sdk',timeout=10).json()['Arn'].endswith('/first-instance-role/'+iid)
        fresh=token();headers={'X-aws-ec2-metadata-token':fresh}
        before=json.loads(metadata(role_path+'first-instance-role',headers=headers)['body'])
        # Force the server-side refresh window without waiting for six hours.
        with sqlite3.connect(issuer_database) as db:
            db.execute("UPDATE local_credentials SET document=json_set(document,'$.Expiration',?) WHERE id=?",(int(time.time())+100,before['AccessKeyId']))
        after=json.loads(metadata(role_path+'first-instance-role',headers=headers)['body'])
        assert after['AccessKeyId']!=before['AccessKeyId']
        ec2.disassociate_iam_instance_profile(AssociationId=aid)
        assert metadata(role_path,headers=headers)['status']==404
        assert ec2.describe_iam_instance_profile_associations(AssociationIds=[aid])['IamInstanceProfileAssociations']==[]
        ec2.associate_iam_instance_profile(InstanceId=iid,IamInstanceProfile={'Name':'second-instance-role'})
        assert session.get(base+'/sdk',timeout=10).json()['Arn'].endswith('/second-instance-role/'+iid)
    finally:
        ec2.terminate_instances(InstanceIds=[iid])
        ec2.delete_security_group(GroupId=group);ec2.delete_subnet(SubnetId=subnet);ec2.delete_vpc(VpcId=vpc)
    assert ec2.describe_iam_instance_profile_associations()['IamInstanceProfileAssociations']==[]


@pytest.mark.parametrize('modular', [False, True], ids=['full', 'ec2-only'])
def test_metadata_token_scope_profile_trust_and_service_build(emulator, vm_tools, modular):
    binary = os.environ.get('AWS_MOCK_EC2_ONLY_BINARY')
    if modular and not binary:
        pytest.skip('Set AWS_MOCK_EC2_ONLY_BINARY to a cli,ec2 build')
    qemu, qemu_img, image = vm_tools
    process, endpoint, database = emulator('--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}')
    iam = client(endpoint, 'iam')
    profile(iam, 'metadata-isolation')
    denied, _ = profile(iam, 'metadata-denied')
    iam.update_assume_role_policy(RoleName='metadata-denied', PolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Principal':{'Service':'ec2.amazonaws.com'},'Action':'sts:AssumeRole'},{'Effect':'Deny','Principal':'*','Action':'sts:AssumeRole','Condition':{'Bool':{'aws:PrincipalIsAWSService':'true'}}}]}))
    if modular:
        process.kill(); process.wait(timeout=10)
        process, _, _ = emulator(executable=binary)
    ec2 = ec2_client(endpoint)
    vpc = ec2.create_vpc(CidrBlock='10.94.0.0/16')['Vpc']['VpcId']
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock='10.94.0.0/24')['Subnet']['SubnetId']
    instances = []
    session = requests.Session(); session.trust_env = False
    try:
        for _ in range(2):
            instances.append(ec2.run_instances(ImageId=AMI, MinCount=1, MaxCount=1, InstanceType='t3.micro', SubnetId=subnet, IamInstanceProfile={'Name':'metadata-isolation'}, MetadataOptions={'HttpTokens':'required'})['Instances'][0]['InstanceId'])
        # Inspect the private backend address to exercise two instances without
        # waiting for cloud-init; real link-local transport is tested above.
        with sqlite3.connect(database) as db:
            seeds = {iid: json.loads(db.execute("SELECT attributes FROM ec2_resources WHERE kind='instance' AND id=?", (iid,)).fetchone()[0])['seedToken'] for iid in instances}
        urls = [f'{endpoint}/__aws_mock/ec2/{iid}/{seeds[iid]}/imds/latest/' for iid in instances]
        response = session.put(urls[0]+'api/token', headers={'X-aws-ec2-metadata-token-ttl-seconds':'60'}, timeout=5)
        assert response.status_code == 200, response.text
        headers = {'X-aws-ec2-metadata-token':response.text}
        assert session.get(urls[0]+'meta-data/instance-id', headers=headers, timeout=5).text == instances[0]
        assert session.get(urls[1]+'meta-data/instance-id', headers=headers, timeout=5).status_code == 401
        assert session.get(urls[0].replace(seeds[instances[0]], 'wrong-secret')+'meta-data/instance-id', headers=headers, timeout=5).status_code == 404
        credentials = session.get(urls[0]+'meta-data/iam/security-credentials/metadata-isolation', headers=headers, timeout=5).json()
        assert credentials['Code'] == 'Success', credentials
        import boto3
        assumed = boto3.client('ec2', endpoint_url=endpoint, region_name='us-east-1', aws_access_key_id=credentials['AccessKeyId'], aws_secret_access_key=credentials['SecretAccessKey'], aws_session_token=credentials['Token'])
        assert assumed.describe_instances(InstanceIds=[instances[0]])['Reservations'][0]['Instances'][0]['InstanceId'] == instances[0]
        aid = ec2.describe_iam_instance_profile_associations(Filters=[{'Name':'instance-id','Values':[instances[0]]}])['IamInstanceProfileAssociations'][0]['AssociationId']
        ec2.replace_iam_instance_profile_association(AssociationId=aid, IamInstanceProfile={'Arn':denied['Arn']})
        rejected = session.get(urls[0]+'meta-data/iam/security-credentials/metadata-denied', headers=headers, timeout=5).json()
        assert rejected['Code'] == 'AssumeRoleUnauthorizedAccess', rejected
        ec2.stop_instances(InstanceIds=instances, Force=True)
        assert session.get(urls[0]+'meta-data/instance-id', headers=headers, timeout=5).status_code == 403
    finally:
        if instances:
            ec2.terminate_instances(InstanceIds=instances, Force=True)
        ec2.delete_subnet(SubnetId=subnet); ec2.delete_vpc(VpcId=vpc)


def test_failed_launch_removes_instance_profile_association(emulator, vm_tools, tmp_path):
    _, qemu_img, image = vm_tools
    _, endpoint, database = emulator('--qemu', str(tmp_path/'missing-qemu'), '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}')
    profile(client(endpoint, 'iam'), 'failed-launch')
    ec2 = ec2_client(endpoint)
    vpc = ec2.create_vpc(CidrBlock='10.94.0.0/16')['Vpc']['VpcId']
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock='10.94.0.0/24')['Subnet']['SubnetId']
    try:
        with pytest.raises(ClientError):
            ec2.run_instances(ImageId=AMI, MinCount=1, MaxCount=1, InstanceType='t3.micro', SubnetId=subnet, IamInstanceProfile={'Name':'failed-launch'})
        assert ec2.describe_iam_instance_profile_associations()['IamInstanceProfileAssociations'] == []
        assert ec2.describe_instances()['Reservations'] == []
        assert ec2.describe_network_interfaces()['NetworkInterfaces'] == []
        assert ec2.describe_volumes()['Volumes'] == []
    finally:
        ec2.delete_subnet(SubnetId=subnet); ec2.delete_vpc(VpcId=vpc)
