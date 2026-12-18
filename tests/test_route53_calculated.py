import sqlite3
import uuid

import boto3
from botocore.config import Config

from test_launch_templates import error
from test_route53 import client
from test_route53_health import alarm, cloudwatch, create, healthy


def calculated(api, reference='calculated', children=(), threshold=1, **changes):
    config = dict(Type='CALCULATED', ChildHealthChecks=list(children), HealthThreshold=threshold)
    config.update(changes)
    return api.create_health_check(CallerReference=reference, HealthCheckConfig=config)['HealthCheck']


def test_calculated_crud_scope_tags_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    child = calculated(api, reference='child', threshold=0)['Id']
    first = calculated(api, children=[child])
    identifier = first['Id']
    assert first['HealthCheckVersion'] == 1
    assert first['HealthCheckConfig']['ChildHealthChecks'] == [child]
    assert first['HealthCheckConfig']['HealthThreshold'] == 1
    assert 'CloudWatchAlarmConfiguration' not in first
    assert calculated(api, children=[child]) == first
    error('HealthCheckAlreadyExists', calculated, api=api, children=[child], threshold=0)
    rows = [h for p in api.get_paginator('list_health_checks').paginate(
        PaginationConfig={'PageSize': '1'}) for h in p['HealthChecks']]
    assert {h['Id'] for h in rows} == {child, identifier}
    assert api.get_health_check_count()['HealthCheckCount'] == 2
    assert client(endpoint, region='eu-west-1').get_health_check(HealthCheckId=identifier)['HealthCheck'] == first
    foreign = client(endpoint, key='222222222222')
    error('NoSuchHealthCheck', foreign.get_health_check, HealthCheckId=identifier)
    error('NoSuchHealthCheck', foreign.update_health_check, HealthCheckId=identifier, HealthThreshold=0)
    error('NoSuchHealthCheck', foreign.delete_health_check, HealthCheckId=identifier)
    error('InvalidInput', calculated, api=foreign, children=[child])
    assert foreign.get_health_check_count()['HealthCheckCount'] == 0
    api.change_tags_for_resource(ResourceType='healthcheck', ResourceId=identifier,
                                AddTags=[dict(Key='purpose', Value='calculated')])
    updated = api.update_health_check(HealthCheckId=identifier, HealthCheckVersion=1,
                                      HealthThreshold=2)['HealthCheck']
    assert updated['HealthCheckVersion'] == 2
    assert updated['HealthCheckConfig']['ChildHealthChecks'] == [child]
    assert not healthy(api, identifier)
    error('HealthCheckVersionMismatch', api.update_health_check, HealthCheckId=identifier,
          HealthCheckVersion=1, HealthThreshold=0)
    process.terminate()
    process.wait(timeout=10)
    emulator()
    assert api.get_health_check(HealthCheckId=identifier)['HealthCheck'] == updated
    assert api.list_tags_for_resource(ResourceType='healthcheck', ResourceId=identifier)[
        'ResourceTagSet']['Tags'] == [dict(Key='purpose', Value='calculated')]
    assert not healthy(api, identifier)
    api.delete_health_check(HealthCheckId=identifier)
    error('NoSuchHealthCheck', api.get_health_check, HealthCheckId=identifier)
    assert api.get_health_check_count()['HealthCheckCount'] == 1


def test_calculated_thresholds_nesting_and_immediate_child_updates(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    alarm(cloudwatch(endpoint))
    good = create(api, reference='good', Disabled=True)['Id']
    bad = create(api, reference='bad', Disabled=True, Inverted=True)['Id']
    parent = calculated(api, children=[good, bad])['Id']
    nested = calculated(api, reference='nested', children=[parent])['Id']
    assert healthy(api, parent) and healthy(api, nested)
    for threshold, expected in [(2, False), (0, True), (256, False), (1, True)]:
        api.update_health_check(HealthCheckId=parent, HealthThreshold=threshold)
        assert healthy(api, parent) is expected
        assert healthy(api, nested) is expected
    api.update_health_check(HealthCheckId=good, Inverted=True)
    assert not healthy(api, parent) and not healthy(api, nested)
    api.update_health_check(HealthCheckId=bad, Inverted=False)
    assert healthy(api, parent) and healthy(api, nested)
    updated = api.update_health_check(HealthCheckId=parent, ChildHealthChecks=[good])['HealthCheck']
    assert updated['HealthCheckConfig']['HealthThreshold'] == 1
    assert updated['HealthCheckConfig']['ChildHealthChecks'] == [good]
    assert not healthy(api, parent) and not healthy(api, nested)
    api.update_health_check(HealthCheckId=parent, Disabled=True)
    assert healthy(api, parent) and healthy(api, nested)
    api.update_health_check(HealthCheckId=parent, Inverted=True)
    assert not healthy(api, parent) and not healthy(api, nested)
    api.update_health_check(HealthCheckId=parent, Disabled=False)
    assert healthy(api, parent) and healthy(api, nested)
    api.update_health_check(HealthCheckId=parent, Inverted=False, ChildHealthChecks=[])
    assert api.get_health_check(HealthCheckId=parent)['HealthCheck']['HealthCheckConfig']['ChildHealthChecks'] == []
    assert not healthy(api, parent)
    api.update_health_check(HealthCheckId=parent, HealthThreshold=0)
    assert healthy(api, parent) and healthy(api, nested)


def test_calculated_deleted_child_is_locally_unhealthy(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    child = calculated(api, reference='child', threshold=0)['Id']
    parent = calculated(api, children=[child])['Id']
    assert healthy(api, parent)
    api.delete_health_check(HealthCheckId=child)
    # Local behavior: dangling children count as unhealthy, without breaking status reads.
    assert not healthy(api, parent)
    assert api.get_health_check_last_failure_reason(HealthCheckId=parent)['HealthCheckObservations']
    assert api.get_health_check(HealthCheckId=parent)['HealthCheck']['HealthCheckConfig']['ChildHealthChecks'] == [child]
    api.update_health_check(HealthCheckId=parent, HealthThreshold=0)
    assert healthy(api, parent)


def test_calculated_missing_children_and_cycles_reject_atomically(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    leaf = calculated(api, reference='leaf', threshold=0)
    parent = calculated(api, children=[leaf['Id']])
    nested = calculated(api, reference='nested', children=[parent['Id']])
    error('InvalidInput', calculated, api=api, reference='missing', children=['missing'])
    for children in [['missing'], [leaf['Id']], [parent['Id']], [nested['Id']]]:
        error('InvalidInput', api.update_health_check, HealthCheckId=leaf['Id'],
              HealthThreshold=1, ChildHealthChecks=children)
        assert api.get_health_check(HealthCheckId=leaf['Id'])['HealthCheck'] == leaf
    assert healthy(api, nested['Id'])
    assert api.get_health_check_count()['HealthCheckCount'] == 3


def test_calculated_validation_rejects_bounds_and_duplicates(emulator):
    _, endpoint, _ = emulator()
    # Disable SDK validation so invalid numeric/list bounds reach the service.
    api = boto3.client('route53', endpoint_url=endpoint, region_name='us-east-1',
                       aws_access_key_id='test', aws_secret_access_key='test',
                       config=Config(parameter_validation=False, retries={'max_attempts': 0}))
    child = calculated(api, reference='child', threshold=0)['Id']
    parent = calculated(api, children=[child])
    for changes in [dict(HealthThreshold=-1), dict(HealthThreshold=257), dict(ChildHealthChecks=[child, child]),
                    dict(ChildHealthChecks=[child] * 257)]:
        error('InvalidInput', calculated, api=api, reference='invalid', **changes)
        error('InvalidInput', api.update_health_check, HealthCheckId=parent['Id'], **changes)
        assert api.get_health_check(HealthCheckId=parent['Id'])['HealthCheck'] == parent
    assert api.get_health_check_count()['HealthCheckCount'] == 2


def test_shared_child_counts_for_both_parents_until_reset(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    leaf = calculated(api, 'leaf', threshold=0)['Id']
    left, right = [calculated(api, ref, [leaf])['Id'] for ref in ('left', 'right')]
    root = calculated(api, 'root', [left, right], 2)['Id']
    assert healthy(api, root)
    api.update_health_check(HealthCheckId=leaf, Inverted=True)
    assert not healthy(api, root)
    api.update_health_check(HealthCheckId=leaf, Inverted=False)
    assert healthy(api, root)
    config = api.update_health_check(HealthCheckId=left, ResetElements=['ChildHealthChecks'])[
        'HealthCheck']['HealthCheckConfig']
    assert not config.get('ChildHealthChecks')
    assert not healthy(api, root)
    assert healthy(api, right)


def test_health_check_account_quota_and_replay(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    kind = 'MAX_HEALTH_CHECKS_BY_OWNER'
    checks = [calculated(api, str(i), threshold=0)['Id'] for i in range(200)]
    assert api.get_account_limit(Type=kind)['Count'] == 200
    process.terminate()
    assert process.wait(timeout=10) == 0
    emulator()
    assert calculated(api, '0', threshold=0)['Id'] == checks[0]
    error('HealthCheckAlreadyExists', calculated, api=api, reference='0', threshold=1)
    error('TooManyHealthChecks', calculated, api=api, reference='overflow')
    assert api.get_health_check_count()['HealthCheckCount'] == 200
    assert calculated(client(endpoint, key='222222222222'), 'overflow')
    api.delete_health_check(HealthCheckId=checks.pop())
    assert api.get_account_limit(Type=kind)['Count'] == 199
    assert calculated(api, 'overflow')['Id'] not in checks


def test_maximum_child_count_and_threshold(emulator):
    process, endpoint, database = emulator()
    api = client(endpoint)
    parent = calculated(api, 'all')['Id']
    seed = calculated(api, 'seed', threshold=0)['Id']
    process.terminate()
    assert process.wait(timeout=10) == 0
    # Import an account above the default 200-check quota to exercise the model's 256 children.
    children = [str(uuid.uuid4()) for _ in range(256)]
    with sqlite3.connect(database) as db:
        db.executemany("""INSERT INTO route53_health_checks(account,id,reference,document,internal)
            SELECT account,?1,?1,json_set(document,'$.Id',?1,'$.CallerReference',?1),internal
            FROM route53_health_checks WHERE id=?2""", [(child, seed) for child in children])
    emulator()
    error('TooManyHealthChecks', calculated, api=api, reference='overflow')
    api.update_health_check(HealthCheckId=parent, ChildHealthChecks=children, HealthThreshold=256)
    assert healthy(api, parent)
    api.update_health_check(HealthCheckId=children[-1], Inverted=True)
    assert not healthy(api, parent)
    api.update_health_check(HealthCheckId=parent, HealthThreshold=255)
    assert healthy(api, parent)
