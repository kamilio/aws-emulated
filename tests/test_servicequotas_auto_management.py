"""Automatic Management stores configuration; it never monitors or sends notifications."""
import sqlite3

import pytest
import requests
from botocore.exceptions import ClientError
from test_sns import client


ARN = 'arn:aws:notifications::123456789012:configuration/abc123'


def configuration(api):
    response = api.get_auto_management_configuration()
    response.pop('ResponseMetadata')
    return response


def test_auto_management_lifecycle_scope_persistence_and_no_side_effects(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint, 'service-quotas')
    quota = dict(ServiceCode='ec2', QuotaCode='L-1216C47A')
    baseline = api.get_service_quota(**quota)['Quota']
    assert configuration(api) == {'OptInStatus': 'DISABLED'}
    with pytest.raises(ClientError, match='NoSuchResourceException'):
        api.update_auto_management(OptInType='NotifyOnly')
    api.start_auto_management(OptInLevel='ACCOUNT', OptInType='NotifyAndAdjust',
                              NotificationArn=ARN, ExclusionList={'ec2': ['L-1216C47A']})
    expected = dict(OptInLevel='ACCOUNT', OptInType='NotifyAndAdjust', OptInStatus='ENABLED',
                    NotificationArn=ARN, ExclusionList={'ec2': [dict(QuotaCode='L-1216C47A', QuotaName=baseline['QuotaName'])]})
    assert configuration(api) == expected
    for other in [client(endpoint, 'service-quotas', account='111111111111'),
                  client(endpoint, 'service-quotas', region='eu-west-1')]:
        assert configuration(other) == {'OptInStatus': 'DISABLED'}
        other.stop_auto_management()
        with pytest.raises(ClientError, match='NoSuchResourceException'):
            other.update_auto_management(OptInType='NotifyOnly')
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert configuration(api) == expected
    api.update_auto_management(OptInType='NotifyOnly')
    expected['OptInType'] = 'NotifyOnly'
    assert configuration(api) == expected
    api.update_auto_management(ExclusionList={})
    expected['ExclusionList'] = {}
    assert configuration(api) == expected
    api.update_auto_management()
    assert configuration(api) == expected
    assert api.get_service_quota(**quota)['Quota'] == baseline
    assert api.list_requested_service_quota_change_history()['RequestedQuotas'] == []
    api.stop_auto_management()
    api.stop_auto_management()
    assert configuration(api) == {'OptInStatus': 'DISABLED'}
    api.start_auto_management(OptInLevel='ACCOUNT', OptInType='NotifyOnly')
    assert configuration(api) == dict(OptInLevel='ACCOUNT', OptInType='NotifyOnly', OptInStatus='ENABLED', ExclusionList={})


def test_auto_management_validation_and_atomic_configuration(emulator):
    _, endpoint, database = emulator()
    api = client(endpoint, 'service-quotas')
    api.start_auto_management(OptInLevel='ACCOUNT', OptInType='NotifyOnly', NotificationArn=ARN)
    saved = configuration(api)
    for kwargs in [dict(OptInType='invalid'), dict(NotificationArn='bad'),
                   dict(ExclusionList={'ec2': ['L-missing']}), dict(ExclusionList={'unknown': []})]:
        with pytest.raises(ClientError, match='IllegalArgumentException|NoSuchResourceException'):
            api.update_auto_management(**kwargs)
        assert configuration(api) == saved
    # Bypass SDK validation to check server-side shapes and required fields.
    for action, payload in [('StartAutoManagement', {}),
                            ('StartAutoManagement', {'OptInLevel': 'ORGANIZATION', 'OptInType': 'NotifyOnly'}),
                            ('UpdateAutoManagement', {'OptInType': None}),
                            ('UpdateAutoManagement', {'NotificationArn': 12}),
                            ('UpdateAutoManagement', {'ExclusionList': []}),
                            ('UpdateAutoManagement', {'ExclusionList': {'ec2': 'L-1216C47A'}}),
                            ('UpdateAutoManagement', {'ExclusionList': {'ec2': [12]}})]:
        response = requests.post(endpoint, headers={'X-Amz-Target': 'ServiceQuotasV20190624.' + action,
                                                    'Content-Type': 'application/x-amz-json-1.1'}, json=payload)
        assert response.status_code == 400
        assert 'IllegalArgumentException' in response.text
        assert configuration(api) == saved
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_auto_management BEFORE UPDATE ON servicequotas_auto_management BEGIN SELECT RAISE(ABORT,'configuration failure'); END")
    with pytest.raises(ClientError, match='InternalError'):
        api.update_auto_management(OptInType='NotifyAndAdjust', ExclusionList={})
    assert configuration(api) == saved
