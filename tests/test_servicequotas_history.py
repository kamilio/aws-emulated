import json
import os
import shutil
import sqlite3
import subprocess
import time

import pytest
from botocore.exceptions import ClientError
from test_sns import client


def request(api, service='ec2', code='L-1216C47A', value=10000, **kwargs):
    return api.request_service_quota_increase(ServiceCode=service, QuotaCode=code, DesiredValue=value, **kwargs)['RequestedQuota']


def test_quota_request_history_support_cases_filters_and_restart(emulator):
    process, endpoint, database = emulator(); api = client(endpoint, 'service-quotas')
    first = request(api, SupportCaseAllowed=False)
    assert first['Status'] == 'NOT_APPROVED' and 'CaseId' not in first
    second = request(api)
    api.create_support_case(RequestId=second['Id'])
    opened = api.get_requested_service_quota_change(RequestId=second['Id'])['RequestedQuota']
    assert opened['Status'] == 'CASE_OPENED' and opened['CaseId'].startswith('local-')
    with pytest.raises(ClientError, match='ResourceAlreadyExistsException'): request(api)
    with pytest.raises(ClientError, match='InvalidResourceStateException'): api.create_support_case(RequestId=first['Id'])
    for _ in range(4): request(api, service='vpc', code='L-FE5A380F', value=20, SupportCaseAllowed=False)
    page = api.list_requested_service_quota_change_history(ServiceCode='vpc', MaxResults=1, Status='NOT_APPROVED')
    assert len(page['RequestedQuotas']) == 1 and page['NextToken']
    with pytest.raises(ClientError, match='InvalidPaginationTokenException'):
        api.list_requested_service_quota_change_history(ServiceCode='ec2', MaxResults=1, Status='NOT_APPROVED', NextToken=page['NextToken'])
    pages = list(api.get_paginator('list_requested_service_quota_change_history').paginate(ServiceCode='vpc', Status='NOT_APPROVED', PaginationConfig={'PageSize': 1}))
    assert sum(len(p['RequestedQuotas']) for p in pages) == 4
    assert len(api.list_requested_service_quota_change_history()['RequestedQuotas']) == 6
    all_page = api.list_requested_service_quota_change_history(MaxResults=1)
    with pytest.raises(ClientError, match='InvalidPaginationTokenException'):
        api.list_requested_service_quota_change_history(ServiceCode='vpc', NextToken=all_page['NextToken'])
    assert api.list_requested_service_quota_change_history(ServiceCode='ec2', Status='CASE_OPENED')['RequestedQuotas'] == [opened]
    assert api.list_requested_service_quota_change_history(ServiceCode='ec2', QuotaRequestedAtLevel='RESOURCE')['RequestedQuotas'] == []
    with sqlite3.connect(database) as db:
        db.execute("UPDATE servicequotas_requests SET document=json_set(document,'$.Created',?) WHERE id=?", (time.time()-91*86400, first['Id']))
    history = api.list_requested_service_quota_change_history_by_quota(ServiceCode='ec2', QuotaCode='L-1216C47A')['RequestedQuotas']
    assert history == [opened]
    process.kill(); process.wait(timeout=10); emulator()
    assert api.get_requested_service_quota_change(RequestId=second['Id'])['RequestedQuota'] == opened
    assert client(endpoint, 'service-quotas', region='eu-west-1').list_requested_service_quota_change_history(ServiceCode='ec2')['RequestedQuotas'] == []
    with pytest.raises(ClientError, match='NoSuchResourceException'):
        client(endpoint, 'service-quotas', account='111122223333').get_requested_service_quota_change(RequestId=second['Id'])


def test_quota_tags_validate_atomically_and_persist(emulator):
    process, endpoint, _ = emulator(); api = client(endpoint, 'service-quotas')
    quota = api.get_service_quota(ServiceCode='ec2', QuotaCode='L-1216C47A')['Quota']
    arn = quota['QuotaArn']
    api.tag_resource(ResourceARN=arn, Tags=[{'Key': 'owner', 'Value': 'local'}, {'Key': 'empty', 'Value': ''}])
    with pytest.raises(ClientError, match='IllegalArgumentException'):
        api.tag_resource(ResourceARN=arn, Tags=[{'Key': 'owner', 'Value': 'changed'}, {'Key': 'aws:invalid', 'Value': 'bad'}])
    assert api.list_tags_for_resource(ResourceARN=arn)['Tags'] == [{'Key': 'empty', 'Value': ''}, {'Key': 'owner', 'Value': 'local'}]
    with pytest.raises(ClientError, match='TooManyTagsException'):
        api.tag_resource(ResourceARN=arn, Tags=[{'Key': str(n), 'Value': 'v'} for n in range(49)])
    api.untag_resource(ResourceARN=arn, TagKeys=['empty', 'absent'])
    process.kill(); process.wait(timeout=10); emulator()
    assert api.list_tags_for_resource(ResourceARN=arn)['Tags'] == [{'Key': 'owner', 'Value': 'local'}]
    with pytest.raises(ClientError, match='NoSuchResourceException'):
        api.tag_resource(ResourceARN=arn.replace('L-1216C47A', 'L-MISSING'), Tags=[{'Key': 'x', 'Value': 'y'}])
    for desired in [0, quota['Value'], quota['Value']-1]:
        with pytest.raises(ClientError, match='IllegalArgumentException'): request(api, value=desired)
    with pytest.raises(ClientError, match='IllegalArgumentException'):
        request(api, ContextId='arn:aws:ec2:us-east-1:000000000000:instance/i-local')


def test_unmodified_aws_cli_history_pagination_and_tags(emulator):
    binary = shutil.which('aws')
    if not binary: pytest.skip('Install AWS CLI to verify quota commands')
    _, endpoint, _ = emulator(); api = client(endpoint, 'service-quotas')
    for _ in range(3): request(api, SupportCaseAllowed=False)
    env = dict(os.environ, AWS_ACCESS_KEY_ID='test', AWS_SECRET_ACCESS_KEY='test', AWS_DEFAULT_REGION='us-east-1', AWS_EC2_METADATA_DISABLED='true', AWS_PAGER='')
    env.pop('AWS_SESSION_TOKEN', None)
    def cli(action, *args):
        raw = subprocess.check_output([binary, '--endpoint-url', endpoint, 'service-quotas', action, *args, '--output', 'json'], env=env)
        return json.loads(raw) if raw else {}
    result = cli('list-requested-service-quota-change-history', '--service-code', 'ec2', '--status', 'NOT_APPROVED', '--page-size', '1')
    assert len(result['RequestedQuotas']) == 3
    quota = cli('get-service-quota', '--service-code', 'ec2', '--quota-code', 'L-1216C47A')['Quota']
    cli('tag-resource', '--resource-arn', quota['QuotaArn'], '--tags', 'Key=owner,Value=cli')
    assert cli('list-tags-for-resource', '--resource-arn', quota['QuotaArn'])['Tags'] == [{'Key': 'owner', 'Value': 'cli'}]
