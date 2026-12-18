from test_instances import ec2_client
from test_launch_templates import error
from test_route53 import client


def test_private_zone_vpc_associations_conflicts_and_restart(emulator):
    process,endpoint,_=emulator();ec2=ec2_client(endpoint);api=client(endpoint)
    first=ec2.create_vpc(CidrBlock='10.85.0.0/16')['Vpc']['VpcId']
    second=ec2.create_vpc(CidrBlock='10.86.0.0/16')['Vpc']['VpcId']
    vpc=lambda value:{'VPCId':value,'VPCRegion':'us-east-1'}
    zone=api.create_hosted_zone(Name='private.example.test',CallerReference='private',VPC=vpc(first))['HostedZone']['Id']
    details=api.get_hosted_zone(Id=zone)
    assert details['HostedZone']['Config']['PrivateZone'] is True and details['VPCs']==[vpc(first)]
    error('ConflictingDomainExists',api.create_hosted_zone,Name='private.example.test',CallerReference='conflict',VPC=vpc(first))
    error('InvalidVPCId',api.associate_vpc_with_hosted_zone,HostedZoneId=zone,VPC={'VPCId':first,'VPCRegion':'eu-west-1'})
    api.associate_vpc_with_hosted_zone(HostedZoneId=zone,VPC=vpc(second))
    api.associate_vpc_with_hosted_zone(HostedZoneId=zone,VPC=vpc(second))
    assert len(api.get_hosted_zone(Id=zone)['VPCs'])==2
    process.kill();process.wait(timeout=10);emulator()
    assert len(api.get_hosted_zone(Id=zone)['VPCs'])==2
    assert api.list_hosted_zones_by_vpc(**vpc(second))['HostedZoneSummaries']==[
        {'HostedZoneId':zone.split('/')[-1],'Name':'private.example.test.','Owner':{'OwningAccount':'000000000000'}}]
    api.disassociate_vpc_from_hosted_zone(HostedZoneId=zone,VPC=vpc(first))
    assert api.list_hosted_zones_by_vpc(**vpc(first))['HostedZoneSummaries']==[]
    error('LastVPCAssociation',api.disassociate_vpc_from_hosted_zone,HostedZoneId=zone,VPC=vpc(second))
    public=api.create_hosted_zone(Name='public.example.test',CallerReference='public')['HostedZone']['Id']
    error('PublicZoneVPCAssociation',api.associate_vpc_with_hosted_zone,HostedZoneId=public,VPC=vpc(second))
    api.delete_hosted_zone(Id=zone);api.delete_hosted_zone(Id=public)
    ec2.delete_vpc(VpcId=first);ec2.delete_vpc(VpcId=second)


def test_route53_http_paths_do_not_capture_signed_s3_requests(emulator):
    import boto3
    import requests
    from botocore.config import Config
    _,endpoint,_=emulator()
    api=boto3.client('s3',endpoint_url=endpoint,region_name='us-east-1',aws_access_key_id='test',aws_secret_access_key='test',config=Config(signature_version='s3v4',s3={'addressing_style':'path'}))
    api.create_bucket(Bucket='2013-04-01')
    api.put_object(Bucket='2013-04-01',Key='hostedzone',Body=b'an S3 object')
    assert api.get_object(Bucket='2013-04-01',Key='hostedzone')['Body'].read()==b'an S3 object'
    url=api.generate_presigned_url('get_object',Params={'Bucket':'2013-04-01','Key':'hostedzone'})
    assert requests.get(url,timeout=5).content==b'an S3 object'
    api.delete_object(Bucket='2013-04-01',Key='hostedzone');api.delete_bucket(Bucket='2013-04-01')


def test_route53_standalone_preserves_ec2_backed_private_zone(emulator):
    import os
    import pytest
    executable=os.environ.get('AWS_MOCK_ROUTE53_ONLY_BINARY')
    if not executable:pytest.skip('Set AWS_MOCK_ROUTE53_ONLY_BINARY to test module switching')
    process,endpoint,_=emulator();ec2=ec2_client(endpoint);api=client(endpoint)
    vpc=ec2.create_vpc(CidrBlock='10.87.0.0/16')['Vpc']['VpcId']
    zone=api.create_hosted_zone(Name='module.private.test',CallerReference='module',VPC={'VPCId':vpc,'VPCRegion':'us-east-1'})['HostedZone']['Id']
    process.kill();process.wait(timeout=10);process,_,_=emulator(executable=executable)
    assert api.get_hosted_zone(Id=zone)['VPCs']==[{'VPCId':vpc,'VPCRegion':'us-east-1'}]
    api.update_hosted_zone_comment(Id=zone,Comment='updated in standalone service')
    process.kill();process.wait(timeout=10);emulator()
    assert api.get_hosted_zone(Id=zone)['HostedZone']['Config']['Comment']=='updated in standalone service'
    api.delete_hosted_zone(Id=zone);ec2.delete_vpc(VpcId=vpc)


def test_private_zone_rejects_cloudfront_traffic_instance(emulator):
    import json
    from test_route53_traffic import document, instance

    _, endpoint, _ = emulator()
    api = client(endpoint)
    vpc = ec2_client(endpoint).create_vpc(CidrBlock='10.85.0.0/16')['Vpc']['VpcId']
    zone = api.create_hosted_zone(Name='traffic.test', CallerReference='edge',
                                  VPC={'VPCId': vpc, 'VPCRegion': 'us-east-1'})['HostedZone']['Id']
    doc = json.loads(document())
    doc['Endpoints']['primary'] = {'Type': 'cloudfront', 'Value': 'd123abcd.cloudfront.net'}
    policy = api.create_traffic_policy(Name='edge', Document=json.dumps(doc))['TrafficPolicy']
    error('InvalidChangeBatch', instance, api=api, zone=zone, p=policy)
    assert not api.list_traffic_policy_instances()['TrafficPolicyInstances']
    assert api.get_hosted_zone(Id=zone)['HostedZone']['ResourceRecordSetCount'] == 2


def test_private_zone_protections_without_accelerated_recovery(emulator):
    from test_route53 import change, record

    _, endpoint, _ = emulator()
    api = client(endpoint)
    vpc = ec2_client(endpoint).create_vpc(CidrBlock='10.91.0.0/16')['Vpc']['VpcId']
    zone = api.create_hosted_zone(Name='jobs.internal', CallerReference='jobs',
        VPC={'VPCId': vpc, 'VPCRegion': 'us-east-1'})['HostedZone']['Id']
    error('InvalidInput', api.update_hosted_zone_features, HostedZoneId=zone, EnableAcceleratedRecovery=True)
    key = {'RecordName': 'worker.jobs.internal.', 'RecordType': 'A'}
    entry = record(key['RecordName'])
    api.create_resource_record_set_protections(HostedZoneId=zone, Protections=[key])
    error('InvalidChangeBatch', lambda: change(api, zone, ('CREATE', entry)))
    api.delete_resource_record_set_protections(HostedZoneId=zone, Protections=[key])
    change(api, zone, ('CREATE', entry))
    assert api.get_hosted_zone(Id=zone)['HostedZone']['ResourceRecordSetCount'] == 3
