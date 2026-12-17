"""Tenant isolation, suppression and global endpoints use local SES captures only."""
import json
import os
import sqlite3
from datetime import datetime, timedelta, timezone

import boto3
import pytest
from botocore.config import Config
from test_rds import error
from test_ses import client as base_client, inbox


def client(endpoint, version='sesv2', region='us-east-1', account='test'):
    return boto3.client(version, endpoint_url=endpoint, region_name=region,
        aws_access_key_id=account, aws_secret_access_key='test',
        config=Config(signature_version='v4', retries={'max_attempts': 0}))


def start(emulator):
    process,endpoint,state=emulator(executable=os.environ.get('AWS_MOCK_SES_BINARY'))
    return process,endpoint,state,client(endpoint,'sesv2')


def arn(kind,name,region='us-east-1'):
    return f'arn:aws:ses:{region}:000000000000:{kind}/{name}'


def setup(api,tenant='first',region='us-east-1'):
    api.create_email_identity(EmailIdentity='example.test')
    api.create_configuration_set(ConfigurationSetName='local')
    api.create_email_template(TemplateName='welcome',TemplateContent={'Subject':'Hi {{name}}','Text':'Hello {{name}}'})
    t=api.create_tenant(TenantName=tenant)
    for kind,n in [('identity','example.test'),('configuration-set','local'),('template','welcome')]:
        api.create_tenant_resource_association(TenantName=tenant,ResourceArn=arn(kind,n,region))
    return t


def send(api,**kwargs):
    return api.send_email(**(dict(FromEmailAddress='sender@example.test',Destination={'ToAddresses':['recipient@example.test']},
        Content={'Simple':{'Subject':{'Data':'local'},'Body':{'Text':{'Data':'captured only'}}}})|kwargs))


def records(state):
    with sqlite3.connect(state) as db:return [json.loads(row[0]) for row in db.execute('SELECT document FROM ses_messages ORDER BY rowid')]


def test_tenant_catalog_associations_filters_tags_restart_and_recreation(emulator):
    process,endpoint,state,api=start(emulator)
    first=setup(api)
    assert first['TenantArn']==arn('tenant','first/'+first['TenantId'])
    assert first['SendingStatus']=='ENABLED' and first['SuppressionAttributes'].get('SuppressionScope','ACCOUNT')=='ACCOUNT'
    second=api.create_tenant(TenantName='second',Tags=[{'Key':'owner','Value':'local'}])
    error('AlreadyExistsException',api.create_tenant,TenantName='first')
    api.create_tenant_resource_association(TenantName='second',ResourceArn=arn('identity','example.test'))
    error('AlreadyExistsException',api.create_tenant_resource_association,TenantName='second',ResourceArn=arn('identity','example.test'))
    assert {t['TenantName'] for t in api.list_resource_tenants(ResourceArn=arn('identity','example.test'))['ResourceTenants']}=={'first','second'}
    first_page=api.list_tenants(PageSize=1)
    assert [t['TenantName'] for t in first_page['Tenants']]==['first']
    assert api.list_tenants(PageSize=1,NextToken=first_page['NextToken'])['Tenants'][0]['TenantName']=='second'
    error('BadRequestException',api.list_tenants,Filter={'SENDING_STATUS':'ENABLED'},NextToken=first_page['NextToken'])
    assert api.list_tenants(Filter={'TENANT_NAME_CONTAINS':'eco','SENDING_STATUS':'ENABLED'})['Tenants'][0]['TenantName']=='second'
    assert api.list_tenant_resources(TenantName='first',Filter={'RESOURCE_TYPE':'EMAIL_TEMPLATE'})['TenantResources']==[{'ResourceType':'EMAIL_TEMPLATE','ResourceArn':arn('template','welcome')}]
    api.tag_resource(ResourceArn=first['TenantArn'],Tags=[{'Key':'owner','Value':'first'}])
    assert api.list_tags_for_resource(ResourceArn=first['TenantArn'])['Tags']==[{'Key':'owner','Value':'first'}]
    api.untag_resource(ResourceArn=first['TenantArn'],TagKeys=['owner'])
    error('BadRequestException',api.create_tenant_resource_association,TenantName='first',ResourceArn=arn('identity','example.test','eu-west-1'))
    assert not client(endpoint,'sesv2',region='eu-west-1').list_tenants()['Tenants']
    assert not client(endpoint,'sesv2',account='222222222222').list_tenants()['Tenants']
    process.kill();process.wait(timeout=10);emulator(executable=os.environ.get('AWS_MOCK_SES_BINARY'))
    assert api.get_tenant(TenantName='first')['Tenant']['TenantId']==first['TenantId']
    api.delete_tenant(TenantName='second')
    assert len(api.list_resource_tenants(ResourceArn=arn('identity','example.test'))['ResourceTenants'])==1
    replacement=api.create_tenant(TenantName='second')
    assert replacement['TenantId']!=second['TenantId'] and not api.list_tenant_resources(TenantName='second')['TenantResources']
    error('NotFoundException',api.list_tags_for_resource,ResourceArn=second['TenantArn'])
    api.delete_email_template(TemplateName='welcome')
    api.create_email_template(TemplateName='welcome',TemplateContent={'Subject':'new','Text':'new'})
    assert not api.list_tenant_resources(TenantName='first',Filter={'RESOURCE_TYPE':'EMAIL_TEMPLATE'})['TenantResources']


def test_tenant_send_requires_all_resources_and_bulk_uses_same_validation(emulator):
    _,endpoint,state,api=start(emulator);setup(api)
    send(api,TenantName='first',ConfigurationSetName='local',Content={'Template':{'TemplateName':'welcome','TemplateData':'{"name":"Reader"}'}})
    record=inbox(endpoint)[0]
    assert record['Subject']=='Hi Reader' and record['TenantName']=='first' and record['TenantId']
    api.delete_tenant_resource_association(TenantName='first',ResourceArn=arn('configuration-set','local'))
    error('NotFoundException',send,api=api,TenantName='first',ConfigurationSetName='local')
    api.put_email_identity_configuration_set_attributes(EmailIdentity='example.test',ConfigurationSetName='local')
    error('NotFoundException',send,api=api,TenantName='first')
    api.create_tenant_resource_association(TenantName='first',ResourceArn=arn('configuration-set','local'))
    api.delete_tenant_resource_association(TenantName='first',ResourceArn=arn('template','welcome'))
    request=dict(FromEmailAddress='sender@example.test',TenantName='first',DefaultContent={'Template':{'TemplateName':'welcome','TemplateData':'{"name":"Bulk"}'}},BulkEmailEntries=[{'Destination':{'ToAddresses':['a@example.test']}}])
    assert api.send_bulk_email(**request)['BulkEmailEntryResults'][0]['Status']=='FAILED'
    api.create_tenant_resource_association(TenantName='first',ResourceArn=arn('template','welcome'))
    assert api.send_bulk_email(**request)['BulkEmailEntryResults'][0]['Status']=='SUCCESS'
    assert len(inbox(endpoint))==2 and inbox(endpoint)[1]['Subject']=='Hi Bulk'
    api.delete_tenant_resource_association(TenantName='first',ResourceArn=arn('identity','example.test'))
    error('NotFoundException',send,api=api,TenantName='first')
    assert len(inbox(endpoint))==2
    send(api)  # Shared resources remain usable without tenant scoping.


def test_suppression_lists_are_isolated_applied_and_persisted(emulator):
    process,endpoint,state,api=start(emulator);setup(api)
    api.create_tenant(TenantName='second',SuppressionAttributes={'SuppressionScope':'TENANT','SuppressedReasons':['BOUNCE']})
    api.create_tenant_resource_association(TenantName='second',ResourceArn=arn('identity','example.test'))
    api.put_suppressed_destination(EmailAddress='recipient@example.test',Reason='BOUNCE')
    send(api,TenantName='first')
    assert inbox(endpoint)[-1]['DeliveryStatus']=='SUPPRESSED' and inbox(endpoint)[-1]['AcceptedRecipients']==[]
    send(api,TenantName='second')
    assert inbox(endpoint)[-1]['DeliveryStatus']=='ACCEPTED'
    api.put_suppressed_destination(EmailAddress='recipient@example.test',Reason='COMPLAINT',TenantName='second')
    send(api,TenantName='second')
    assert inbox(endpoint)[-1]['DeliveryStatus']=='ACCEPTED'
    api.put_tenant_suppression_attributes(TenantName='second',SuppressionScope='TENANT',SuppressedReasons=['BOUNCE','COMPLAINT'])
    send(api,TenantName='second',Destination={'ToAddresses':['recipient@example.test','delivered@example.test']})
    last=inbox(endpoint)[-1]
    assert last['DeliveryStatus']=='PARTIALLY_SUPPRESSED' and last['AcceptedRecipients']==['delivered@example.test']
    assert api.get_suppressed_destination(EmailAddress='recipient@example.test')['SuppressedDestination']['Reason']=='BOUNCE'
    assert api.get_suppressed_destination(EmailAddress='recipient@example.test',TenantName='second')['SuppressedDestination']['Reason']=='COMPLAINT'
    assert not api.list_suppressed_destinations(TenantName='first')['SuppressedDestinationSummaries']
    rows=api.list_suppressed_destinations(TenantName='second',Reasons=['COMPLAINT'],StartDate=datetime.now(timezone.utc)-timedelta(hours=1),EndDate=datetime.now(timezone.utc)+timedelta(hours=1))['SuppressedDestinationSummaries']
    assert len(rows)==1
    api.put_suppressed_destination(EmailAddress='z@example.test',Reason='BOUNCE',TenantName='second')
    page=api.list_suppressed_destinations(TenantName='second',PageSize=1)
    assert len(api.list_suppressed_destinations(TenantName='second',PageSize=1,NextToken=page['NextToken'])['SuppressedDestinationSummaries'])==1
    error('BadRequestException',api.list_suppressed_destinations,TenantName='first',NextToken=page['NextToken'])
    process.kill();process.wait(timeout=10);emulator(executable=os.environ.get('AWS_MOCK_SES_BINARY'))
    api.put_tenant_suppression_attributes(TenantName='second',SuppressionScope='ACCOUNT',SuppressedReasons=['BOUNCE','COMPLAINT'])
    send(api,TenantName='second');assert inbox(endpoint)[-1]['SuppressedRecipients'][0]['Reason']=='BOUNCE'
    api.put_account_suppression_attributes(SuppressedReasons=[])
    assert api.get_account()['SuppressionAttributes']['SuppressedReasons']==[]
    send(api,TenantName='first');assert inbox(endpoint)[-1]['DeliveryStatus']=='ACCEPTED'
    api.delete_suppressed_destination(EmailAddress='recipient@example.test',TenantName='second')
    error('NotFoundException',api.get_suppressed_destination,EmailAddress='recipient@example.test',TenantName='second')
    api.delete_tenant(TenantName='second');api.create_tenant(TenantName='second')
    assert not api.list_suppressed_destinations(TenantName='second')['SuppressedDestinationSummaries']


def test_global_endpoint_routes_local_captures_and_paused_region_failover(emulator):
    process,endpoint,state,api=start(emulator)
    other=client(endpoint,'sesv2',region='eu-west-1')
    for a,r in [(api,'us-east-1'),(other,'eu-west-1')]:setup(a,region=r)
    error('BadRequestException',api.create_multi_region_endpoint,EndpointName='bad',Details={'RoutesDetails':[{'Region':'us-east-1'}]})
    endpoint_id=api.create_multi_region_endpoint(EndpointName='global',Details={'RoutesDetails':[{'Region':'eu-west-1'}]},Tags=[{'Key':'local','Value':'yes'}])['EndpointId']
    info=api.get_multi_region_endpoint(EndpointName='global')
    assert info['Status']=='READY' and info['Routes']==[{'Region':'us-east-1'},{'Region':'eu-west-1'}]
    assert api.list_multi_region_endpoints()['MultiRegionEndpoints'][0]['Regions']==['us-east-1','eu-west-1']
    assert api.list_tags_for_resource(ResourceArn=arn('multi-region-endpoint','global'))['Tags']==[{'Key':'local','Value':'yes'}]
    error('NotFoundException',other.get_multi_region_endpoint,EndpointName='global')
    for _ in range(4):send(api,EndpointId=endpoint_id,TenantName='first',ConfigurationSetName='local')
    assert [r['SendingRegion'] for r in records(state)]==['us-east-1','eu-west-1']*2
    assert all(r['EndpointId']==endpoint_id and r['TenantName']=='first' for r in records(state))
    api.put_account_sending_attributes(SendingEnabled=False)
    send(api,EndpointId=endpoint_id,TenantName='first');assert records(state)[-1]['Region']=='eu-west-1'
    other.put_account_sending_attributes(SendingEnabled=False)
    error('SendingPausedException',send,api=api,EndpointId=endpoint_id)
    assert len(records(state))==5
    other.put_account_sending_attributes(SendingEnabled=True)
    process.kill();process.wait(timeout=10);emulator(executable=os.environ.get('AWS_MOCK_SES_BINARY'))
    send(other,EndpointId=endpoint_id,TenantName='first');assert records(state)[-1]['Region']=='eu-west-1'
    api.delete_multi_region_endpoint(EndpointName='global')
    error('NotFoundException',send,api=other,EndpointId=endpoint_id)
    assert not api.list_multi_region_endpoints()['MultiRegionEndpoints']


def test_configuration_suppression_precedence_empty_and_scope_overrides(emulator):
    _,endpoint,state,api=start(emulator);setup(api)
    api.put_suppressed_destination(EmailAddress='Account@Example.test',Reason='BOUNCE')
    api.put_suppressed_destination(EmailAddress='tenant@example.test',Reason='COMPLAINT',TenantName='first')
    api.put_tenant_suppression_attributes(TenantName='first',SuppressionScope='TENANT',SuppressedReasons=['COMPLAINT'])
    destination={'ToAddresses':['account@example.test','tenant@example.test','clear@example.test']}
    send(api,TenantName='first',ConfigurationSetName='local',Destination=destination)
    assert inbox(endpoint)[-1]['AcceptedRecipients']==['account@example.test','clear@example.test']
    api.put_configuration_set_suppression_options(ConfigurationSetName='local',SuppressionScope='ACCOUNT')
    send(api,TenantName='first',ConfigurationSetName='local',Destination=destination)
    assert inbox(endpoint)[-1]['DeliveryStatus']=='ACCEPTED'  # Tenant COMPLAINT reasons still apply.
    api.put_configuration_set_suppression_options(ConfigurationSetName='local',SuppressionScope='ACCOUNT',SuppressedReasons=['BOUNCE'])
    send(api,TenantName='first',ConfigurationSetName='local',Destination=destination)
    assert inbox(endpoint)[-1]['SuppressedRecipients']==[{'EmailAddress':'account@example.test','Reason':'BOUNCE'}]
    assert inbox(endpoint)[-1]['AcceptedRecipients']==['tenant@example.test','clear@example.test']
    error('NotFoundException',api.get_suppressed_destination,EmailAddress='account@example.test')
    api.put_configuration_set_suppression_options(ConfigurationSetName='local',SuppressedReasons=[])
    send(api,TenantName='first',ConfigurationSetName='local',Destination=destination)
    assert inbox(endpoint)[-1]['DeliveryStatus']=='ACCEPTED'
    assert api.get_configuration_set(ConfigurationSetName='local')['SuppressionOptions']['SuppressedReasons']==[]
    api.put_configuration_set_suppression_options(ConfigurationSetName='local')
    send(api,TenantName='first',ConfigurationSetName='local',Destination=destination)
    assert inbox(endpoint)[-1]['SuppressedRecipients'][0]['EmailAddress']=='tenant@example.test'
    api.put_configuration_set_suppression_options(ConfigurationSetName='local',SuppressionScope='TENANT')
    error('BadRequestException',send,api=api,ConfigurationSetName='local',Destination=destination)
    error('BadRequestException',api.put_tenant_suppression_attributes,TenantName='first',SuppressedReasons=[])
    api.create_configuration_set(ConfigurationSetName='disabled',SuppressionOptions={'SuppressedReasons':[]})
    send(api,ConfigurationSetName='disabled',Destination=destination)
    assert inbox(endpoint)[-1]['DeliveryStatus']=='ACCEPTED'


def test_global_bulk_chooses_one_region_for_mixed_success_request(emulator):
    _,endpoint,state,api=start(emulator);other=client(endpoint,'sesv2',region='eu-west-1')
    for a,r in [(api,'us-east-1'),(other,'eu-west-1')]:setup(a,region=r)
    endpoint_id=api.create_multi_region_endpoint(EndpointName='bulk',Details={'RoutesDetails':[{'Region':'eu-west-1'}]})['EndpointId']
    request=dict(EndpointId=endpoint_id,TenantName='first',FromEmailAddress='sender@example.test',DefaultContent={'Template':{'TemplateName':'welcome','TemplateData':'{"name":"Bulk"}'}},BulkEmailEntries=[
        {'Destination':{'ToAddresses':['one@example.test']}},
        {'Destination':{'ToAddresses':['bad@example.test']},'ReplacementEmailContent':{'ReplacementTemplate':{'ReplacementTemplateData':'{}'}}},
        {'Destination':{'ToAddresses':['two@example.test']}}])
    for region in ['us-east-1','eu-west-1']:
        result=api.send_bulk_email(**request)['BulkEmailEntryResults']
        assert [item['Status'] for item in result]==['SUCCESS','INVALID_PARAMETER_VALUE','SUCCESS']
        assert [r['SendingRegion'] for r in records(state)[-2:]]==[region,region]


def test_default_sdk_sigv4a_global_endpoint(emulator):
    pytest.importorskip('awscrt',reason='Default SDK global endpoints require optional botocore[crt]')
    _,endpoint,state,api=start(emulator)
    other=client(endpoint,'sesv2',region='eu-west-1')
    for a,r in [(api,'us-east-1'),(other,'eu-west-1')]:setup(a,region=r)
    endpoint_id=api.create_multi_region_endpoint(EndpointName='default-sdk',Details={'RoutesDetails':[{'Region':'eu-west-1'}]})['EndpointId']
    default=base_client(endpoint,'sesv2')
    for _ in range(2):send(default,EndpointId=endpoint_id,TenantName='first')
    assert [r['SendingRegion'] for r in records(state)]==['us-east-1','eu-west-1']
