"""Native SDK coverage for durable, scoped syslog configurations."""
import time

import pytest
from botocore.exceptions import ClientError
from test_logs import client


def test_syslog_lifecycle_restart_and_log_group_deletion(emulator,name):
    process,endpoint,_=emulator();api=client(endpoint)
    api.create_log_group(logGroupName=name)
    arn=api.describe_log_groups(logGroupNamePrefix=name)['logGroups'][0]['logGroupArn']
    assert api.list_syslog_configurations()['syslogConfigurations']==[]
    before=int(time.time()*1000)
    api.put_syslog_configuration(logGroupIdentifier=name,vpcEndpointId='vpce-a1')
    created=api.list_syslog_configurations(logGroupIdentifier=arn)['syslogConfigurations']
    assert len(created)==1
    assert created[0]['logGroupArn']==arn and created[0]['sourceType']=='VPCE'
    assert created[0]['vpcEndpointId']=='vpce-a1'
    assert before<=created[0]['createdAt']<=int(time.time()*1000)
    api.put_syslog_configuration(logGroupIdentifier=arn,vpcEndpointId='vpce-a1')
    assert api.list_syslog_configurations()['syslogConfigurations']==created
    api.put_syslog_configuration(logGroupIdentifier=name,vpcEndpointId='vpce-b2')
    updated=api.list_syslog_configurations()['syslogConfigurations']
    assert updated==[{**created[0],'vpcEndpointId':'vpce-b2'}]
    process.kill();process.wait(timeout=10);emulator()
    assert api.list_syslog_configurations()['syslogConfigurations']==updated
    api.delete_syslog_configuration(logGroupIdentifier=arn,vpcEndpointId='vpce-a1')
    assert api.list_syslog_configurations()['syslogConfigurations']==updated
    api.delete_syslog_configuration(logGroupIdentifier=name,vpcEndpointId='vpce-b2')
    assert api.list_syslog_configurations()['syslogConfigurations']==[]
    api.delete_syslog_configuration(logGroupIdentifier=name)
    api.put_syslog_configuration(logGroupIdentifier=name)
    optional=api.list_syslog_configurations()['syslogConfigurations']
    assert len(optional)==1 and 'vpcEndpointId' not in optional[0]
    api.delete_log_group(logGroupName=name)
    assert api.list_syslog_configurations()['syslogConfigurations']==[]
    api.create_log_group(logGroupName=name)
    assert api.list_syslog_configurations(logGroupIdentifier=name)['syslogConfigurations']==[]


def test_syslog_filters_pagination_and_account_region_isolation(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint)
    for suffix,vpce in [('a','vpce-a1'),('b','vpce-b2'),('c','vpce-a1')]:
        api.create_log_group(logGroupName=name+'-'+suffix)
        api.put_syslog_configuration(logGroupIdentifier=name+'-'+suffix,vpcEndpointId=vpce)
    all_rows=api.list_syslog_configurations(maxResults=0)['syslogConfigurations']
    assert len(all_rows)==3
    expected=[row for row in all_rows if row['vpcEndpointId']=='vpce-a1']
    assert api.list_syslog_configurations(vpcEndpointId='vpce-a1')['syslogConfigurations']==expected
    assert api.list_syslog_configurations(logGroupIdentifier=name+'-b',vpcEndpointId='vpce-a1')['syslogConfigurations']==[]
    assert len(api.list_syslog_configurations(logGroupIdentifier=name+'-a',vpcEndpointId='vpce-a1')['syslogConfigurations'])==1
    page=api.list_syslog_configurations(maxResults=1)
    assert len(page['syslogConfigurations'])==1 and page.get('nextToken')
    first_token=page['nextToken'];rows=page['syslogConfigurations'][:];tokens=set()
    while page.get('nextToken'):
        assert page['nextToken'] not in tokens
        tokens.add(page['nextToken'])
        page=api.list_syslog_configurations(maxResults=1,nextToken=page['nextToken'])
        assert len(page['syslogConfigurations'])<=1
        rows.extend(page['syslogConfigurations'])
    assert rows==all_rows
    page=api.list_syslog_configurations(vpcEndpointId='vpce-a1',maxResults=1)
    assert page['syslogConfigurations']==expected[:1]
    assert api.list_syslog_configurations(vpcEndpointId='vpce-a1',maxResults=1,nextToken=page['nextToken'])['syslogConfigurations']==expected[1:]
    with pytest.raises(ClientError,match='InvalidParameterException'):
        api.list_syslog_configurations(vpcEndpointId='vpce-b2',nextToken=first_token)
    for other in [client(endpoint,account='111222333444'),client(endpoint,region='eu-west-1')]:
        assert other.list_syslog_configurations()['syslogConfigurations']==[]
        with pytest.raises(ClientError,match='InvalidParameterException'):
            other.list_syslog_configurations(nextToken=first_token)
        other.create_log_group(logGroupName=name+'-a')
        other.put_syslog_configuration(logGroupIdentifier=name+'-a',vpcEndpointId='vpce-c3')
        isolated=other.list_syslog_configurations()['syslogConfigurations']
        assert len(isolated)==1 and isolated[0]['vpcEndpointId']=='vpce-c3'
        other.delete_syslog_configuration(logGroupIdentifier=name+'-a')
    assert api.list_syslog_configurations()['syslogConfigurations']==all_rows


def test_syslog_invalid_input_preserves_configuration(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint)
    api.create_log_group(logGroupName=name)
    api.put_syslog_configuration(logGroupIdentifier=name,vpcEndpointId='vpce-a1')
    original=api.list_syslog_configurations()['syslogConfigurations']
    for endpoint_id in ['', 'vpc-a1', 'vpce-', 'vpce-G1', 'vpce-'+'a'*65]:
        for operation in [api.put_syslog_configuration,api.delete_syslog_configuration,api.list_syslog_configurations]:
            with pytest.raises(ClientError,match='InvalidParameterException'):
                operation(logGroupIdentifier=name,vpcEndpointId=endpoint_id)
    for operation in [api.put_syslog_configuration,api.delete_syslog_configuration]:
        with pytest.raises(ClientError,match='ResourceNotFoundException'):
            operation(logGroupIdentifier=name+'-missing')
        with pytest.raises(ClientError,match='InvalidParameterException'):
            operation(logGroupIdentifier='')
    for maximum in [-1,51]:
        with pytest.raises(ClientError,match='InvalidParameterException'):
            api.list_syslog_configurations(maxResults=maximum)
    for token in ['', 'invalid-token']:
        with pytest.raises(ClientError,match='InvalidParameterException'):
            api.list_syslog_configurations(nextToken=token)
    assert api.list_syslog_configurations()['syslogConfigurations']==original


def test_syslog_resume_after_marker_deletion_and_page_resize(emulator, name):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    for i in range(53):
        group = f'{name}-{i:02}'
        api.create_log_group(logGroupName=group)
        api.put_syslog_configuration(logGroupIdentifier=group, vpcEndpointId='vpce-abcd')
    page = api.list_syslog_configurations(maxResults=0)
    assert len(page['syslogConfigurations']) == 50
    api.delete_log_group(logGroupName=name + '-49')
    page = api.list_syslog_configurations(nextToken=page['nextToken'], maxResults=3)
    assert [v['logGroupArn'].split(':')[-1] for v in page['syslogConfigurations']] == [
        name + '-50', name + '-51', name + '-52']
    assert 'nextToken' not in page
