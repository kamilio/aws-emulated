"""EKS identity with independent IAM and STS, without copying signing secrets."""
import json
import os
import sqlite3

import pytest
import requests
from test_discovered_logs import services
from test_eks import client, network
from test_eks_auth import session_client, token
from test_sts import trust


@pytest.fixture
def independent(emulator, services, tmp_path):
    iam_process, iam_endpoint, iam_db = services('iam')
    sts_process, sts_endpoint, sts_db = services('sts')
    binary = os.environ.get('AWS_MOCK_EKS_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_EKS_BINARY')
    process, endpoint, db = emulator('--service-endpoints', str(tmp_path/'endpoints.json'), '--docker', '/nonexistent/eks-identity-test', executable=binary)
    return client(iam_endpoint, 'iam'), client(sts_endpoint, 'sts'), client(endpoint), db, process, iam_process, sts_process, iam_db, sts_db


def active(api, db, **options):
    api.create_cluster(**network(api.meta.endpoint_url), **options)
    # Catalog/authentication tests do not need a Kubernetes runtime. Native tests
    # below exercise the same webhook with actual Kubernetes and RBAC.
    with sqlite3.connect(db) as sql:
        sql.execute("UPDATE eks_clusters SET document=json_set(document,'$.status','ACTIVE')")
        return json.loads(sql.execute('SELECT internal FROM eks_clusters').fetchone()[0])


def review(api, internal, bearer):
    response = requests.post(api.meta.endpoint_url+'/_aws/eks/auth/'+internal['id']+'/'+internal['authSecret'],
                             json={'apiVersion':'authentication.k8s.io/v1','kind':'TokenReview','spec':{'token':bearer}}, timeout=15)
    assert response.status_code == 200, response.text
    return response.json()['status']


def test_independent_access_entry_and_signed_user_token(independent):
    iam, _, eks, db, *_ = independent
    internal = active(eks, db, accessConfig={'authenticationMode':'API'})
    user = iam.create_user(UserName='reader', Path='/teams/')['User']
    key = iam.create_access_key(UserName='reader')['AccessKey']
    eks.create_access_entry(clusterName='app', principalArn=user['Arn'], username='remote-reader', kubernetesGroups=['readers'])
    result = review(eks, internal, token(credentials=key))
    assert result['authenticated'] and result['user']['username'] == 'remote-reader'
    assert result['user']['groups'] == ['readers']
    assert not review(eks, internal, token(credentials={**key, 'SecretAccessKey':'wrong'}))['authenticated']


def test_independent_role_creator_preserves_original_role_path_and_id(independent):
    iam, sts, eks, db, *_ = independent
    role = iam.create_role(RoleName='creator', Path='/teams/', AssumeRolePolicyDocument=json.dumps(trust()))['Role']
    key = sts.assume_role(RoleArn=role['Arn'], RoleSessionName='first')['Credentials']
    identity = session_client(sts.meta.endpoint_url, 'sts', key)
    bodies = []
    identity.meta.events.register('after-call.sts.GetCallerIdentity', lambda http_response, **_: bodies.append(http_response.content))
    assert identity.get_caller_identity()['Arn'].endswith('/creator/first')
    assert b'<RoleArn>' not in bodies[0]
    creator = session_client(eks.meta.endpoint_url, 'eks', key)
    internal = active(creator, db, accessConfig={'authenticationMode':'API'})
    assert internal['creator'] == {'arn':role['Arn'], 'id':role['RoleId']}
    fresh = sts.assume_role(RoleArn=role['Arn'], RoleSessionName='second')['Credentials']
    assert review(eks, internal, token(credentials=fresh))['authenticated']


@pytest.mark.parametrize('kind', ['user', 'role'])
def test_signature_scope_revocation_outages_restart_and_secret_isolation(independent, services, emulator, tmp_path, kind):
    import time
    from test_service_discovery import publish
    iam, sts, eks, db, process, iam_process, sts_process, _, sts_db = independent
    internal = active(eks, db, accessConfig={'authenticationMode':'API'})
    if kind == 'user':
        principal = iam.create_user(UserName='member')['User']
        key = iam.create_access_key(UserName='member')['AccessKey']
    else:
        principal = iam.create_role(RoleName='member', Path='/path/', AssumeRolePolicyDocument=json.dumps(trust()))['Role']
        key = sts.assume_role(RoleArn=principal['Arn'], RoleSessionName='dev@example')['Credentials']
    eks.create_access_entry(clusterName='app', principalArn=principal['Arn'])
    bearer = token(credentials=key)
    assert review(eks, internal, bearer)['authenticated']
    for options in [{'cluster':'wrong'}, {'age':901}, {'age':-601}, {'expires':901}, {'endpoint':'https://attacker.invalid'}, {'endpoint':'http://127.0.0.1:9'}, {'region':'cn-north-1','endpoint':'https://sts.cn-north-1.amazonaws.com.cn'}]:
        assert not review(eks, internal, token(credentials=key, **options))['authenticated']
    for options in [{'endpoint':sts.meta.endpoint_url}, {'endpoint':eks.meta.endpoint_url}, {'region':'us-west-2','endpoint':'https://sts.us-west-2.amazonaws.com'}, {'age':120}]:
        assert review(eks, internal, token(credentials=key, **options))['authenticated']
    if kind == 'role':
        for session in [None, 'incorrect']:
            assert not review(eks, internal, token(credentials={**key, 'SessionToken':session}))['authenticated']
    owner = 'iam' if kind == 'user' else 'sts'
    source_process = iam_process if kind == 'user' else sts_process
    source_process.kill(); source_process.wait(timeout=10)
    assert not review(eks, internal, bearer)['authenticated']
    # Entry metadata and idempotent requests remain usable during an IAM outage.
    assert eks.describe_access_entry(clusterName='app', principalArn=principal['Arn'])['accessEntry']['principalArn'] == principal['Arn']
    services(owner)
    publish(tmp_path, {name:url for name,url in services.endpoints.items() if name!=owner})
    assert not review(eks, internal, bearer)['authenticated']
    publish(tmp_path, services.endpoints)
    process.kill(); process.wait(timeout=10)
    emulator(executable=os.environ['AWS_MOCK_EKS_BINARY'])
    assert review(eks, internal, bearer)['authenticated']
    if kind == 'user': iam.update_access_key(UserName='member', AccessKeyId=key['AccessKeyId'], Status='Inactive')
    else:
        with sqlite3.connect(sts_db) as sql:
            sql.execute("UPDATE local_credentials SET document=json_set(document,'$.Expiration',?) WHERE id=?", [time.time()-1,key['AccessKeyId']])
    assert not review(eks, internal, bearer)['authenticated']
    with sqlite3.connect(db) as sql:
        assert not sql.execute("SELECT name FROM sqlite_master WHERE name IN ('iam_resources','local_credentials')").fetchall()
    for path in [db,db.with_name(db.name+'-wal'),db.parent/'server.log']:
        if path.exists():
            data=path.read_bytes()
            for secret in [key['SecretAccessKey'],key.get('SessionToken'),bearer]:
                if secret: assert secret.encode() not in data


@pytest.mark.parametrize('kind', ['user','role'])
def test_recreated_principal_does_not_inherit_access(independent, kind):
    iam, sts, eks, db, *_ = independent
    internal = active(eks, db, accessConfig={'authenticationMode':'API'})
    def create():
        if kind == 'user':
            principal = iam.create_user(UserName='recreated')['User']
            return principal, iam.create_access_key(UserName='recreated')['AccessKey']
        principal = iam.create_role(RoleName='recreated', AssumeRolePolicyDocument=json.dumps(trust()))['Role']
        return principal, sts.assume_role(RoleArn=principal['Arn'], RoleSessionName='session')['Credentials']
    old, key = create()
    eks.create_access_entry(clusterName='app', principalArn=old['Arn'])
    assert review(eks, internal, token(credentials=key))['authenticated']
    if kind == 'user':
        iam.delete_access_key(UserName='recreated', AccessKeyId=key['AccessKeyId'])
        iam.delete_user(UserName='recreated')
    else: iam.delete_role(RoleName='recreated')
    new, fresh = create()
    assert new['Arn'] == old['Arn'] and new['UserId' if kind=='user' else 'RoleId'] != old['UserId' if kind=='user' else 'RoleId']
    assert not review(eks, internal, token(credentials=fresh))['authenticated']
    eks.delete_access_entry(clusterName='app', principalArn=new['Arn'])
    eks.create_access_entry(clusterName='app', principalArn=new['Arn'])
    assert review(eks, internal, token(credentials=fresh))['authenticated']


def test_access_entry_binding_rollback_and_outage_replays(independent, services):
    from botocore.exceptions import ClientError
    iam, _, eks, db, _, iam_process, *_ = independent
    active(eks, db, accessConfig={'authenticationMode':'API'})
    user = iam.create_user(UserName='atomic')['User']
    request = dict(clusterName='app', principalArn=user['Arn'], clientRequestToken='stable')
    with sqlite3.connect(db) as sql:
        sql.execute("CREATE TRIGGER reject_binding BEFORE INSERT ON eks_remote_principals BEGIN SELECT RAISE(ABORT,'injected binding failure'); END")
    with pytest.raises(ClientError): eks.create_access_entry(**request)
    with sqlite3.connect(db) as sql:
        assert not sql.execute('SELECT arn FROM eks_remote_principals').fetchall()
        assert not sql.execute('SELECT principal FROM eks_access_entries WHERE principal=?',[user['Arn']]).fetchall()
        sql.execute('DROP TRIGGER reject_binding')
    entry = eks.create_access_entry(**request)['accessEntry']
    iam_process.kill(); iam_process.wait(timeout=10)
    assert eks.create_access_entry(**request)['accessEntry'] == entry
    with pytest.raises(ClientError) as error: eks.create_access_entry(**{**request,'username':'changed'})
    assert error.value.response['Error']['Code']=='InvalidParameterException'
    services('iam')


def test_remote_verification_never_relays_and_failed_key_binding_denies(independent):
    iam, sts, eks, db, *_ = independent
    internal = active(eks, db, accessConfig={'authenticationMode':'API'})
    user = iam.create_user(UserName='local-owner')['User']
    key = iam.create_access_key(UserName='local-owner')['AccessKey']
    eks.create_access_entry(clusterName='app', principalArn=user['Arn'])
    bearer=token(credentials=key)
    response=requests.post(sts.meta.endpoint_url, json={'Token':bearer,'ClusterName':'app','Endpoint':eks.meta.endpoint_url},
                           headers={'x-amz-target':'AwsEmulatedCredentials.VerifyEksToken'}, timeout=5)
    assert response.status_code==401,response.text
    with sqlite3.connect(db) as sql:
        sql.execute("CREATE TRIGGER reject_key BEFORE INSERT ON discovered_credentials BEGIN SELECT RAISE(ABORT,'injected key failure'); END")
    assert not review(eks, internal, bearer)['authenticated']
    with sqlite3.connect(db) as sql:
        assert not sql.execute('SELECT id FROM discovered_credentials').fetchall()
        sql.execute('DROP TRIGGER reject_key')
    assert review(eks, internal, bearer)['authenticated']


def test_principal_lookup_and_token_verification_release_eks_database(independent, services, tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from test_secretsmanager_discovered_writes import delayed_kms
    iam, _, eks, db, *_ = independent
    internal=active(eks, db, accessConfig={'authenticationMode':'API'})
    user=iam.create_user(UserName='concurrent')['User'];key=iam.create_access_key(UserName='concurrent')['AccessKey']
    arn=eks.describe_cluster(name='app')['cluster']['arn']
    for action in ['GetUser','VerifyEksToken']:
        with delayed_kms(services,tmp_path,iam.meta.endpoint_url,action=action,service='iam') as (accepted,release), ThreadPoolExecutor() as executor:
            if action=='GetUser': future=executor.submit(eks.create_access_entry,clusterName='app',principalArn=user['Arn'])
            else: future=executor.submit(review,eks,internal,token(credentials=key))
            try:
                assert accepted.wait(5)
                eks.tag_resource(resourceArn=arn,tags={'concurrent':action})
            finally:release.set()
            assert future.result(timeout=5)
        assert eks.list_tags_for_resource(resourceArn=arn)['tags']['concurrent']==action


def test_remote_authority_survives_local_modules_and_discovery_removal(independent, services, emulator):
    from botocore.exceptions import ClientError
    full=os.environ.get('AWS_MOCK_EKS_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_EKS_FULL_BINARY')
    iam, _, eks, db, process, *_=independent
    internal=active(eks,db,accessConfig={'authenticationMode':'API'})
    user=iam.create_user(UserName='upgrade')['User'];key=iam.create_access_key(UserName='upgrade')['AccessKey']
    eks.create_access_entry(clusterName='app',principalArn=user['Arn'])
    assert review(eks,internal,token(credentials=key))['authenticated']
    process.kill();process.wait(timeout=10)
    process,_,_=emulator(executable=full)
    eks.delete_access_entry(clusterName='app',principalArn=user['Arn'])
    eks.create_access_entry(clusterName='app',principalArn=user['Arn'])
    assert review(eks,internal,token(credentials=key))['authenticated']
    # A saved remote principal cannot be redirected to the new empty local IAM.
    process.kill();process.wait(timeout=10)
    emulator('--docker','/nonexistent/eks-identity-test',executable=full)
    assert not review(eks,internal,token(credentials=key))['authenticated']
    eks.delete_access_entry(clusterName='app',principalArn=user['Arn'])
    with pytest.raises(ClientError) as error:eks.create_access_entry(clusterName='app',principalArn=user['Arn'])
    assert error.value.response['Error']['Code']=='ServiceDisabled'


@pytest.mark.parametrize('region,partition,suffix',[('cn-northwest-1','aws-cn','amazonaws.com.cn'),('us-gov-east-1','aws-us-gov','amazonaws.com')])
def test_cross_account_partition_principals_and_tokens(independent, region, partition, suffix):
    iam, _, eks, db, *_=independent
    remote=client(iam.meta.endpoint_url,'iam',account='111222333444',region=region)
    user=remote.create_user(UserName='foreign',Path='/team/')['User'];key=remote.create_access_key(UserName='foreign')['AccessKey']
    endpoint=eks.meta.endpoint_url
    eks=client(endpoint,region=region);ec2=client(endpoint,'ec2',region=region)
    vpc=ec2.create_vpc(CidrBlock='10.80.0.0/16')['Vpc']['VpcId']
    subnets=[ec2.create_subnet(VpcId=vpc,CidrBlock=f'10.80.{i}.0/24',AvailabilityZone=region+zone)['Subnet']['SubnetId'] for i,zone in enumerate(['a','b'])]
    eks.create_cluster(name='app',version='1.35',roleArn=f'arn:{partition}:iam::000000000000:role/cluster',resourcesVpcConfig={'subnetIds':subnets},accessConfig={'authenticationMode':'API'})
    with sqlite3.connect(db) as sql:
        sql.execute("UPDATE eks_clusters SET document=json_set(document,'$.status','ACTIVE')")
        internal=json.loads(sql.execute('SELECT internal FROM eks_clusters').fetchone()[0])
    eks.create_access_entry(clusterName='app',principalArn=user['Arn'])
    bearer=token(credentials=key,region=region,endpoint=f'https://sts.{region}.{suffix}')
    assert review(eks,internal,bearer)['authenticated']
    assert not review(eks,internal,token(credentials=key))['authenticated']


def test_legacy_local_principals_and_tokens_survive_removing_iam(emulator, tmp_path):
    legacy=os.environ.get('AWS_MOCK_EKS_LEGACY_BINARY')
    if not legacy:pytest.skip('Set AWS_MOCK_EKS_LEGACY_BINARY')
    from test_service_discovery import publish
    process,endpoint,db=emulator('--docker','/nonexistent/eks-identity-test',executable=legacy)
    iam=client(endpoint,'iam');eks=client(endpoint)
    internal=active(eks,db,accessConfig={'authenticationMode':'API'})
    user=iam.create_user(UserName='legacy')['User'];key=iam.create_access_key(UserName='legacy')['AccessKey']
    eks.create_access_entry(clusterName='app',principalArn=user['Arn'])
    publish(tmp_path,{})
    process.kill();process.wait(timeout=10)
    process,_,_=emulator('--docker','/nonexistent/eks-identity-test','--service-endpoints',str(tmp_path/'endpoints.json'),executable=os.environ['AWS_MOCK_EKS_BINARY'])
    assert review(eks,internal,token(credentials=key))['authenticated']
    eks.delete_access_entry(clusterName='app',principalArn=user['Arn'])
    eks.create_access_entry(clusterName='app',principalArn=user['Arn'])
    assert review(eks,internal,token(credentials=key))['authenticated']
    with sqlite3.connect(db) as sql:
        assert not sql.execute('SELECT arn FROM eks_remote_principals').fetchall()
    process.kill();process.wait(timeout=10)
    process,_,_=emulator(executable=legacy)
    iam.delete_access_key(UserName='legacy',AccessKeyId=key['AccessKeyId'])
    process.kill();process.wait(timeout=10)
    emulator(executable=os.environ['AWS_MOCK_EKS_BINARY'])
    assert not review(eks,internal,token(credentials=key))['authenticated']
