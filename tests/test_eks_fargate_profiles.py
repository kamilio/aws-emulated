"""Fargate control-plane metadata using a synthetic cluster; no compute runtime."""
import json
import sqlite3

from test_eks import client, rejects


def seed(database, endpoint, name='app'):
    ec2 = client(endpoint,'ec2')
    vpc = ec2.create_vpc(CidrBlock='10.80.0.0/16')['Vpc']['VpcId']
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock='10.80.1.0/24')['Subnet']['SubnetId']
    document = {'name': name, 'status': 'ACTIVE', 'resourcesVpcConfig': {'vpcId': vpc, 'subnetIds': [subnet]}}
    with sqlite3.connect(database) as db:
        db.execute('INSERT INTO eks_clusters(account,region,name,document,internal) VALUES(?,?,?,?,?)',
                   ('000000000000', 'us-east-1', name, json.dumps(document), json.dumps({'id': name})))
    return subnet


def request(name='web'):
    return dict(clusterName='app', fargateProfileName=name,
                podExecutionRoleArn='arn:aws:iam::000000000000:role/pods',
                selectors=[{'namespace': 'app-*', 'labels': {'app': 'web?'}}])


def test_fargate_lifecycle_tags_pagination_and_persistence(emulator):
    process, endpoint, database = emulator()
    subnet = seed(database, endpoint)
    api = client(endpoint)
    args = dict(request(), clientRequestToken='stable', tags={'stage': 'dev'})
    profile = api.create_fargate_profile(**args)['fargateProfile']
    assert profile['status'] == 'ACTIVE'
    assert profile['subnets'] == [subnet]
    assert profile['selectors'] == args['selectors']
    assert '/app/web/' in profile['fargateProfileArn']
    assert api.create_fargate_profile(**args)['fargateProfile'] == profile
    rejects(api.create_fargate_profile, **dict(args, selectors=[{'namespace': 'changed'}]))
    rejects(api.create_fargate_profile, 'ResourceInUseException', **request())
    api.create_fargate_profile(**request('batch'))
    page = api.list_fargate_profiles(clusterName='app', maxResults=1)
    assert page['fargateProfileNames'] == ['batch']
    assert api.list_fargate_profiles(clusterName='app', nextToken=page['nextToken'])['fargateProfileNames'] == ['web']
    seed(database, endpoint, 'other')
    rejects(api.list_fargate_profiles, clusterName='other', nextToken=page['nextToken'])
    rejects(api.list_fargate_profiles, clusterName='app', nextToken='invalid')
    arn = profile['fargateProfileArn']
    api.tag_resource(resourceArn=arn, tags={'team': 'platform'})
    api.untag_resource(resourceArn=arn, tagKeys=['stage'])
    assert api.list_tags_for_resource(resourceArn=arn)['tags'] == {'team': 'platform'}
    for foreign in [client(endpoint, account='111111111111'), client(endpoint, region='eu-west-1')]:
        rejects(foreign.describe_fargate_profile, 'ResourceNotFoundException', clusterName='app', fargateProfileName='web')
        rejects(foreign.list_tags_for_resource, 'ResourceNotFoundException', resourceArn=arn)
    rejects(api.delete_cluster, 'ResourceInUseException', name='app')
    process.terminate()
    process.wait(timeout=20)
    # Synthetic clusters have no Kubernetes runtime to recover.
    with sqlite3.connect(database) as db:
        db.execute("UPDATE eks_clusters SET document=json_set(document,'$.status','FAILED')")
    _, endpoint, _ = emulator()
    api = client(endpoint)
    assert api.describe_fargate_profile(clusterName='app', fargateProfileName='web')['fargateProfile']['tags'] == {'team': 'platform'}
    for name in ['web', 'batch']:
        assert api.delete_fargate_profile(clusterName='app', fargateProfileName=name)['fargateProfile']['status'] == 'DELETING'
        rejects(api.describe_fargate_profile, 'ResourceNotFoundException', clusterName='app', fargateProfileName=name)
    assert api.list_fargate_profiles(clusterName='app')['fargateProfileNames'] == []
    rejects(api.list_tags_for_resource, 'ResourceNotFoundException', resourceArn=arn)
    with sqlite3.connect(database) as db:
        db.execute("UPDATE eks_clusters SET document=json_set(document,'$.status','ACTIVE') WHERE name='app'")
    recreated = api.create_fargate_profile(**request())['fargateProfile']
    assert recreated['fargateProfileArn'] != arn


def test_fargate_validation_and_atomic_tags(emulator):
    _, endpoint, database = emulator()
    subnet = seed(database, endpoint)
    api = client(endpoint)
    for changes in [
        {'fargateProfileName': 'eks-reserved'}, {'fargateProfileName': 'invalid/name'},
        {'podExecutionRoleArn': 'arn:aws:iam::111111111111:role/pods'},
        {'subnets': ['bad']}, {'subnets': []},
        {'selectors': []}, {'selectors': [{'namespace': 'app'}] * 6},
        {'selectors': [{'namespace': 'UPPER'}]},
        {'selectors': [{'namespace': 'app', 'labels': {'bad key': 'value'}}]},
        {'tags': {'aws:reserved': 'value'}},
    ]:
        rejects(api.create_fargate_profile, **dict(request(), **changes))
    assert api.list_fargate_profiles(clusterName='app')['fargateProfileNames'] == []
    profile = api.create_fargate_profile(**request(), tags={str(n): 'value' for n in range(50)})['fargateProfile']
    rejects(api.tag_resource, resourceArn=profile['fargateProfileArn'], tags={'overflow': 'value'})
    assert len(api.list_tags_for_resource(resourceArn=profile['fargateProfileArn'])['tags']) == 50
    with sqlite3.connect(database) as db:
        db.execute("UPDATE eks_clusters SET document=json_set(document,'$.status','CREATING') WHERE name='app'")
    rejects(api.create_fargate_profile, 'ResourceInUseException', **request('other'))
    rejects(api.create_fargate_profile, 'ResourceNotFoundException', **dict(request(), clusterName='missing'))
