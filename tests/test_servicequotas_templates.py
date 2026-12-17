"""Local templates persist configuration only; association never propagates to Organizations accounts."""
import sqlite3

import pytest
from botocore.exceptions import ClientError
from test_sns import client


def entry(api, region='us-east-1', value=100, service='ec2', quota='L-1216C47A'):
    return api.put_service_quota_increase_request_into_template(ServiceCode=service,QuotaCode=quota,
        AwsRegion=region,DesiredValue=value)['ServiceQuotaIncreaseRequestInTemplate']


def test_template_association_lifecycle_persistence_and_no_propagation(emulator):
    process,endpoint,_=emulator();api=client(endpoint,'service-quotas')
    baseline=api.get_service_quota(ServiceCode='ec2',QuotaCode='L-1216C47A')['Quota']['Value']
    assert api.get_association_for_service_quota_template()['ServiceQuotaTemplateAssociationStatus']=='DISASSOCIATED'
    with pytest.raises(ClientError,match='ServiceQuotaTemplateNotInUseException'):api.disassociate_service_quota_template()
    requested=entry(api)
    assert requested==dict(ServiceCode='ec2',ServiceName='Amazon Elastic Compute Cloud (Amazon EC2)',QuotaCode='L-1216C47A',
        QuotaName='Running On-Demand Standard (A, C, D, H, I, M, R, T, Z) instances',DesiredValue=100.0,AwsRegion='us-east-1',Unit='None',GlobalQuota=False)
    api.associate_service_quota_template();api.associate_service_quota_template()
    regional=client(endpoint,'service-quotas',region='eu-west-1')
    assert regional.get_association_for_service_quota_template()['ServiceQuotaTemplateAssociationStatus']=='ASSOCIATED'
    assert regional.get_service_quota_increase_request_from_template(ServiceCode='ec2',QuotaCode='L-1216C47A',AwsRegion='us-east-1')['ServiceQuotaIncreaseRequestInTemplate']==requested
    other=client(endpoint,'service-quotas',account='111111111111')
    assert other.get_association_for_service_quota_template()['ServiceQuotaTemplateAssociationStatus']=='DISASSOCIATED'
    assert other.list_service_quota_increase_requests_in_template()['ServiceQuotaIncreaseRequestInTemplateList']==[]
    assert not api.list_requested_service_quota_change_history()['RequestedQuotas']
    assert api.get_service_quota(ServiceCode='ec2',QuotaCode='L-1216C47A')['Quota']['Value']==baseline
    process.kill();process.wait(timeout=10);emulator()
    assert api.get_association_for_service_quota_template()['ServiceQuotaTemplateAssociationStatus']=='ASSOCIATED'
    api.disassociate_service_quota_template()
    assert api.get_association_for_service_quota_template()['ServiceQuotaTemplateAssociationStatus']=='DISASSOCIATED'
    assert entry(api,value=200)['DesiredValue']==200
    assert len(api.list_service_quota_increase_requests_in_template()['ServiceQuotaIncreaseRequestInTemplateList'])==1
    api.delete_service_quota_increase_request_from_template(ServiceCode='ec2',QuotaCode='L-1216C47A',AwsRegion='us-east-1')
    for operation in [api.get_service_quota_increase_request_from_template,api.delete_service_quota_increase_request_from_template]:
        with pytest.raises(ClientError,match='NoSuchResourceException'):operation(ServiceCode='ec2',QuotaCode='L-1216C47A',AwsRegion='us-east-1')


def test_template_filters_scoped_cursor_and_ten_entry_limit(emulator):
    _,endpoint,_=emulator();api=client(endpoint,'service-quotas')
    regions=['us-east-1','us-east-2','us-west-1','us-west-2','eu-west-1','eu-west-2','eu-west-3','eu-central-1','ap-south-1','ap-northeast-1']
    for region in regions:entry(api,region=region)
    with pytest.raises(ClientError,match='QuotaExceededException'):entry(api,region='sa-east-1')
    assert entry(api,region='us-east-1',value=500)['DesiredValue']==500
    first=api.list_service_quota_increase_requests_in_template(MaxResults=2)
    assert len(first['ServiceQuotaIncreaseRequestInTemplateList'])==2 and first['NextToken']
    pages=list(api.get_paginator('list_service_quota_increase_requests_in_template').paginate(PaginationConfig={'PageSize':2}))
    rows=[row for page in pages for row in page['ServiceQuotaIncreaseRequestInTemplateList']]
    assert len(rows)==10 and {row['AwsRegion'] for row in rows}==set(regions)
    for api2,kwargs in [(api,{'ServiceCode':'lambda'}),(api,{'AwsRegion':'us-east-1'}),(client(endpoint,'service-quotas',account='111111111111'),{})]:
        with pytest.raises(ClientError,match='InvalidPaginationTokenException'):
            api2.list_service_quota_increase_requests_in_template(NextToken=first['NextToken'],**kwargs)
    assert len(api.list_service_quota_increase_requests_in_template(ServiceCode='ec2',AwsRegion='us-west-2')['ServiceQuotaIncreaseRequestInTemplateList'])==1
    removed=first['ServiceQuotaIncreaseRequestInTemplateList'][0]
    api.delete_service_quota_increase_request_from_template(**{k:removed[k] for k in ['ServiceCode','QuotaCode','AwsRegion']})
    rest=api.list_service_quota_increase_requests_in_template(NextToken=first['NextToken'])['ServiceQuotaIncreaseRequestInTemplateList']
    assert rest==rows[2:]
    global_entry=entry(api,service='organizations',quota='L-E619E033')
    assert global_entry['GlobalQuota'] is True


def test_template_validation_region_limits_and_atomic_updates(emulator):
    _,endpoint,database=emulator();api=client(endpoint,'service-quotas')
    saved=entry(api)
    for value in [0,5,10000000001]:
        with pytest.raises(ClientError,match='IllegalArgumentException'):entry(api,value=value)
    for quota in ['bad code','L-missing']:
        with pytest.raises(ClientError,match='IllegalArgumentException|NoSuchResourceException'):entry(api,quota=quota)
    for region in ['ap-east-1','cn-north-1','us-gov-west-1']:
        with pytest.raises(ClientError,match='TemplatesNotAvailableInRegionException'):entry(api,region=region)
        with pytest.raises(ClientError,match='TemplatesNotAvailableInRegionException'):client(endpoint,'service-quotas',region=region).associate_service_quota_template()
    with pytest.raises(ClientError,match='InvalidPaginationTokenException'):api.list_service_quota_increase_requests_in_template(NextToken='broken')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_template BEFORE UPDATE ON servicequotas_templates BEGIN SELECT RAISE(ABORT,'template update failure'); END")
    with pytest.raises(ClientError,match='InternalError'):entry(api,value=200)
    assert api.get_service_quota_increase_request_from_template(ServiceCode='ec2',QuotaCode='L-1216C47A',AwsRegion='us-east-1')['ServiceQuotaIncreaseRequestInTemplate']==saved
