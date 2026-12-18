"""Attachment reports for synthetic ECS resources; no ENIs or runtime required."""
import json
import sqlite3
import uuid

import pytest
from botocore.exceptions import ClientError

from test_ecs import client, start
from test_ecs_instances import register


@pytest.fixture
def attachments(emulator):
    _, endpoint, database = start(emulator)
    api = client(endpoint)
    api.create_cluster(clusterName='default')
    instance = register(api, attributes=[{'name': 'ecs.capability.external'}])
    definition = api.register_task_definition(family='attachment-reports', networkMode='bridge',
        containerDefinitions=[{'name': 'web', 'image': 'attachment-reports:fixture',
                               'memory': 32}])['taskDefinition']['taskDefinitionArn']
    tasks = []
    for _ in range(2):
        response = api.start_task(taskDefinition=definition,
            containerInstances=[instance['containerInstanceArn']])
        assert response['failures'] == []
        tasks.append(response['tasks'][0]['taskArn'])
    ids = [str(uuid.uuid4()) for _ in range(4)]
    # Synthetic bridge tasks have no ENIs. Seed only their attachment metadata.
    with sqlite3.connect(database) as db:
        for table, arn, owned_ids in [
            ('ecs_tasks', tasks[0], ids[:2]),
            ('ecs_tasks', tasks[1], ids[2:3]),
            ('ecs_container_instances', instance['containerInstanceArn'], ids[3:]),
        ]:
            rows = [{'id': id, 'type': 'ElasticNetworkInterface', 'status': 'PRECREATED',
                     'details': [{'name': 'networkInterfaceId', 'value': 'eni-fixture'}]}
                    for id in owned_ids]
            db.execute(f"UPDATE {table} SET document=json_set(document,'$.attachments',json(?)) WHERE arn=?",
                       [json.dumps(rows), arn])
    return api, tasks, instance['containerInstanceArn'], ids, database


def describe(api, tasks, instance):
    return [*api.describe_tasks(tasks=tasks)['tasks'],
            api.describe_container_instances(containerInstances=[instance])['containerInstances'][0]]


def test_attachment_batch_versions_retries_and_restart(attachments, emulator):
    api, tasks, instance, ids, _ = attachments
    before = describe(api, tasks, instance)
    reports = [{'attachmentArn': f'arn:aws:ecs:us-east-1:000000000000:attachment/default/{id}',
                'status': 'ATTACHED'} for id in ids]
    assert api.submit_attachment_state_changes(attachments=reports)['acknowledgment']
    after = describe(api, tasks, instance)
    for old, new in zip(before, after):
        assert new['version'] == old['version'] + 1
        assert all(row['status'] == 'ATTACHED' for row in new['attachments'])
        assert [row['details'] for row in new['attachments']] == [row['details'] for row in old['attachments']]
        assert new['attachments'] == [dict(row, status='ATTACHED') for row in old['attachments']]
    assert api.submit_attachment_state_changes(attachments=reports)['acknowledgment']
    assert describe(api, tasks, instance) == after
    emulator.stop()
    start(emulator)
    assert describe(api, tasks, instance) == after
    detached = [{'attachmentArn': id, 'status': 'DETACHED'} for id in ids]
    assert api.submit_attachment_state_changes(attachments=detached)['acknowledgment']
    terminal = describe(api, tasks, instance)
    for old, new in zip(after, terminal):
        assert new['version'] == old['version'] + 1
        assert all(row['status'] == 'DETACHED' for row in new['attachments'])
    for retry in [detached, reports]:
        assert api.submit_attachment_state_changes(attachments=retry)['acknowledgment']
        assert describe(api, tasks, instance) == terminal
    emulator.stop()
    start(emulator)
    assert describe(api, tasks, instance) == terminal


def test_invalid_attachment_batches_are_atomic_across_owners(attachments):
    api, tasks, instance, ids, _ = attachments
    before = describe(api, tasks, instance)
    valid = [{'attachmentArn': ids[0], 'status': 'ATTACHED'},
             {'attachmentArn': ids[2], 'status': 'ATTACHED'},
             {'attachmentArn': ids[3], 'status': 'ATTACHED'}]
    for invalid in [
        {'attachmentArn': 'missing', 'status': 'ATTACHED'},
        {'attachmentArn': ids[1], 'status': 'INVALID'},
        {'attachmentArn': ids[0], 'status': 'DETACHED'},
        {'attachmentArn': f'arn:aws:ecs:us-east-1:000000000000:attachment/{ids[0]}',
         'status': 'ATTACHED'},
    ]:
        with pytest.raises(ClientError) as caught:
            api.submit_attachment_state_changes(attachments=[*valid, invalid])
        assert caught.value.response['Error']['Code'] == 'InvalidParameterException'
        assert describe(api, tasks, instance) == before


def test_attachment_reports_respect_cluster_account_and_region(attachments):
    api, tasks, instance, ids, _ = attachments
    before = describe(api, tasks, instance)
    api.create_cluster(clusterName='other')
    for cluster, reference in [
        ('other', ids[0]),
        ('default', f'arn:aws:ecs:us-east-1:000000000000:attachment/other/{ids[0]}'),
        ('default', f'arn:aws:ecs:us-west-2:000000000000:attachment/{ids[0]}'),
        ('default', f'arn:aws:ecs:us-east-1:111111111111:attachment/{ids[0]}'),
    ]:
        with pytest.raises(ClientError) as caught:
            api.submit_attachment_state_changes(cluster=cluster,
                attachments=[{'attachmentArn': reference, 'status': 'ATTACHED'}])
        assert caught.value.response['Error']['Code'] == 'InvalidParameterException'
        assert describe(api, tasks, instance) == before
    for foreign in [client(api.meta.endpoint_url, account='111111111111'),
                    client(api.meta.endpoint_url, region='us-west-2')]:
        foreign.create_cluster(clusterName='default')
        with pytest.raises(ClientError) as caught:
            foreign.submit_attachment_state_changes(
                attachments=[{'attachmentArn': ids[0], 'status': 'ATTACHED'}])
        assert caught.value.response['Error']['Code'] == 'InvalidParameterException'
        assert describe(api, tasks, instance) == before


def test_terminal_owners_and_deleted_attachments_do_not_resurrect(attachments):
    api, tasks, instance, ids, database = attachments
    api.submit_task_state_change(task=tasks[0], status='STOPPED')
    api.deregister_container_instance(containerInstance=instance, force=True)
    with sqlite3.connect(database) as db:
        db.execute("UPDATE ecs_tasks SET document=json_set(document,'$.attachments[0].status','DELETED') WHERE arn=?",
                   [tasks[1]])
    before = describe(api, tasks, instance)
    for status in ['ATTACHED', 'DETACHED']:
        assert api.submit_attachment_state_changes(attachments=[
            {'attachmentArn': id, 'status': status} for id in ids])['acknowledgment']
        assert describe(api, tasks, instance) == before
    with pytest.raises(ClientError) as caught:
        api.submit_attachment_state_changes(attachments=[
            {'attachmentArn': ids[0], 'status': 'INVALID'}])
    assert caught.value.response['Error']['Code'] == 'InvalidParameterException'
    assert describe(api, tasks, instance) == before


def test_task_attachment_reports_share_resolution_and_atomic_validation(attachments):
    api, tasks, instance, ids, _ = attachments
    before = describe(api, tasks, instance)
    for invalid in [ids[2], ids[3], 'missing']:
        with pytest.raises(ClientError) as caught:
            api.submit_task_state_change(task=tasks[0], status='RUNNING', attachments=[
                {'attachmentArn': ids[0], 'status': 'ATTACHED'},
                {'attachmentArn': invalid, 'status': 'ATTACHED'}])
        assert caught.value.response['Error']['Code'] == 'InvalidParameterException'
        assert describe(api, tasks, instance) == before
    report = [{'attachmentArn': f'arn:aws:ecs:us-east-1:000000000000:attachment/{id}',
               'status': 'DETACHED'} for id in ids[:2]]
    assert api.submit_task_state_change(task=tasks[0], attachments=report)['acknowledgment']
    detached = describe(api, tasks, instance)
    assert detached[0]['version'] == before[0]['version'] + 1
    assert all(row['status'] == 'DETACHED' for row in detached[0]['attachments'])
    assert detached[1:] == before[1:]
    for status in ['DETACHED', 'ATTACHED']:
        assert api.submit_task_state_change(task=tasks[0], attachments=[
            {'attachmentArn': id, 'status': status} for id in ids[:2]])['acknowledgment']
        assert describe(api, tasks, instance) == detached


def test_attachment_and_agent_events_reach_eventbridge_once(attachments):
    from test_sns import client as service, queue, messages

    api, tasks, instance, ids, _ = attachments
    endpoint = api.meta.endpoint_url
    events, sqs = service(endpoint, 'events'), service(endpoint, 'sqs')
    url, target = queue(sqs, 'ecs-updates')
    events.put_rule(Name='updates', EventPattern=json.dumps({'source': ['aws.ecs'],
        'detail-type': ['ECS Task State Change', 'ECS Container Instance State Change']}))
    events.put_targets(Rule='updates', Targets=[{'Id': 'updates', 'Arn': target}])
    reports = [{'attachmentArn': item, 'status': 'ATTACHED'} for item in ids]
    for _ in range(2):
        api.submit_attachment_state_changes(attachments=reports)
    received = [json.loads(m['Body']) for m in messages(sqs, url, count=3)]
    assert sorted(e['resources'][0] for e in received) == sorted([instance, *tasks])
    cluster = api.describe_clusters(clusters=['default'])['clusters'][0]['clusterArn']
    for event in received:
        assert event['detail']['clusterArn'] == cluster
        assert all(a['status'] == 'ATTACHED' for a in event['detail']['attachments'])
    agent = register(api, versionInfo={'agentVersion': '1.80.0'})['containerInstanceArn']
    api.update_container_agent(containerInstance=agent)
    changes = [json.loads(m['Body']) for m in messages(sqs, url, count=5, wait=5)]
    assert all(e['resources'] == [agent] and e['detail-type'] == 'ECS Container Instance State Change'
               for e in changes)
    details = sorted((e['detail'] for e in changes), key=lambda d: d['version'])
    assert [d['agentUpdateStatus'] for d in details] == ['PENDING','STAGING','STAGED','UPDATING','UPDATED']
    assert not sqs.receive_message(QueueUrl=url, WaitTimeSeconds=1).get('Messages')
