"""ELB owns durable references and rejects stale independent Auto Scaling work."""
import sqlite3
import uuid

import pytest
import requests
from botocore.exceptions import ClientError

from test_discovered_logs import services
from test_elbv2 import network
from test_sns import client


def rpc(endpoint, action, payload, account='000000000000', region='us-east-1'):
    return requests.post(endpoint, json=payload, headers={
        'x-amz-target': 'AwsEmulatedElbv2.' + action,
        'authorization': f'AWS4-HMAC-SHA256 Credential={account}/19700101/{region}/elasticloadbalancing/aws4_request, SignedHeaders=host, Signature=local',
    }, timeout=15)


def success(endpoint, action, payload):
    response = rpc(endpoint, action, payload)
    assert response.status_code == 200, response.text
    return response.json()


@pytest.fixture
def targets(services):
    ep, ee, ed = services('ec2')
    process, endpoint, database = services('elasticloadbalancing')
    ec2, elb = client(ee, 'ec2'), client(endpoint, 'elbv2')
    vpc, subnets = network(ec2)
    def create(name, kind='instance', vpc=vpc):
        return elb.create_target_group(Name=name, Protocol='HTTP', Port=80, TargetType=kind, VpcId=vpc)['TargetGroups'][0]['TargetGroupArn']
    groups = [create('first'), create('second')]
    request = dict(owner=f'arn:aws:autoscaling:us-east-1:000000000000:autoScalingGroup:{uuid.uuid4()}:autoScalingGroupName/workers', token=uuid.uuid4().hex, groups=groups, vpc=vpc)
    return endpoint, database, elb, ec2, request, create, process, ep


def test_reference_scope_validation_idempotence_and_restart(targets, services):
    endpoint, database, elb, ec2, request, create, process, ep = targets
    first = success(endpoint, 'AcquireAutoScalingTargets', request)
    assert set(first['groups']) == set(request['groups'])
    assert success(endpoint, 'AcquireAutoScalingTargets', request) == first
    for arn in request['groups']:
        with pytest.raises(ClientError, match='ResourceInUse'): elb.delete_target_group(TargetGroupArn=arn)
    assert rpc(endpoint, 'AcquireAutoScalingTargets', dict(request, groups=request['groups'][:1])).status_code == 400
    for account, region in [('111111111111', 'us-east-1'), ('000000000000', 'eu-west-1')]:
        assert rpc(endpoint, 'GetAutoScalingTargets', request, account, region).status_code == 400
    assert rpc(endpoint, 'ReleaseAutoScalingTargets', dict(request, owner=request['owner']+'-other')).status_code == 400
    for change in [dict(vpc='vpc-missing'), dict(groups=[create('ip-targets', 'ip')]), dict(groups=['arn:missing'])]:
        response = rpc(endpoint, 'AcquireAutoScalingTargets', dict(request, token=uuid.uuid4().hex, **change))
        assert response.status_code == 400, response.text
    process.kill(); process.wait(timeout=15); services('elasticloadbalancing')
    ep.kill(); ep.wait(timeout=15)
    assert success(endpoint, 'GetAutoScalingTargets', request) == first
    for arn in request['groups']:
        with pytest.raises(ClientError, match='ResourceInUse'): elb.delete_target_group(TargetGroupArn=arn)
    success(endpoint, 'ReleaseAutoScalingTargets', request)
    success(endpoint, 'ReleaseAutoScalingTargets', request)
    assert rpc(endpoint, 'AcquireAutoScalingTargets', request).status_code == 400
    for arn in request['groups']: elb.delete_target_group(TargetGroupArn=arn)
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name IN ('autoscaling_groups','ec2_resources')").fetchall()


def test_release_before_late_acquisition_and_overlapping_references(targets):
    endpoint, _, elb, _, request, *_ = targets
    success(endpoint, 'ReleaseAutoScalingTargets', request)
    assert rpc(endpoint, 'AcquireAutoScalingTargets', request).status_code == 400
    first = dict(request, token=uuid.uuid4().hex)
    second = dict(first, token=uuid.uuid4().hex, groups=first['groups'][1:])
    success(endpoint, 'AcquireAutoScalingTargets', first)
    success(endpoint, 'AcquireAutoScalingTargets', second)
    success(endpoint, 'ReleaseAutoScalingTargets', first)
    elb.delete_target_group(TargetGroupArn=first['groups'][0])
    with pytest.raises(ClientError, match='ResourceInUse'): elb.delete_target_group(TargetGroupArn=first['groups'][1])
    success(endpoint, 'ReleaseAutoScalingTargets', second)
    elb.delete_target_group(TargetGroupArn=first['groups'][1])


def test_revision_replay_stale_updates_and_atomic_failures(targets):
    endpoint, database, elb, _, request, *_ = targets
    success(endpoint, 'AcquireAutoScalingTargets', request)
    update = dict(owner=request['owner'], token=request['token'], revision=1, targets={request['groups'][0]: []})
    first = success(endpoint, 'SyncAutoScalingTargets', update)
    assert success(endpoint, 'SyncAutoScalingTargets', update) == first
    assert rpc(endpoint, 'SyncAutoScalingTargets', dict(update, targets={})).status_code == 400
    changed = dict(update, revision=2, targets={request['groups'][1]: []})
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_update BEFORE UPDATE ON elbv2_autoscaling_updates BEGIN SELECT RAISE(ABORT,'checkpoint failed'); END")
    assert rpc(endpoint, 'SyncAutoScalingTargets', changed).status_code >= 500
    assert success(endpoint, 'SyncAutoScalingTargets', update) == first
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_update')
    success(endpoint, 'SyncAutoScalingTargets', changed)
    assert rpc(endpoint, 'SyncAutoScalingTargets', update).status_code == 400
    invalid = dict(changed, revision=3, targets={request['groups'][0]: ['i-00000000000000000']})
    assert rpc(endpoint, 'SyncAutoScalingTargets', invalid).status_code == 400
    # Failed validation did not consume the revision.
    success(endpoint, 'SyncAutoScalingTargets', dict(changed, revision=3))
    success(endpoint, 'ReleaseAutoScalingTargets', request)
    assert rpc(endpoint, 'SyncAutoScalingTargets', dict(changed, revision=4)).status_code == 400


def test_failed_acquisition_does_not_pin_any_target_group(targets):
    endpoint, database, elb, _, request, *_ = targets
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_reference BEFORE INSERT ON elbv2_autoscaling_references BEGIN SELECT RAISE(ABORT,'reference failed'); END")
    assert rpc(endpoint, 'AcquireAutoScalingTargets', request).status_code >= 500
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_reference')
    for arn in request['groups']: elb.delete_target_group(TargetGroupArn=arn)
