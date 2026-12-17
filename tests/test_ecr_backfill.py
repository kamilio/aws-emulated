import sqlite3
import time

from test_ecr import client, fails, manifest
from test_ecr_replication import rule


def configure(api, regions=('us-west-2',)):
    rules = [rule(region) for region in regions]
    api.put_replication_configuration(replicationConfiguration={'rules': rules})
    return [entry['destinations'][0] for entry in rules]


def start(api, destination):
    job = api.start_replication_backfill(destination=destination)
    assert job['status'] == 'PREPARING' and job['destination'] == destination
    return job['replicationBackfillId']


def wait(api, job, expected='COMPLETE', **kwargs):
    deadline = time.monotonic() + 18
    while time.monotonic() < deadline:
        result = api.describe_replication_backfill_results(replicationBackfillId=job, **kwargs)
        if result['status'] == expected:
            return result
        assert result['status'] in ('PREPARING', 'IN_PROGRESS', 'STOPPING'), result
        assert 'results' not in result
        time.sleep(.08)
    raise AssertionError(result)


def populate(api, name, count):
    api.create_repository(repositoryName=name)
    body = manifest(api, name)
    for index in range(count):
        api.put_image(repositoryName=name, imageManifest=body, imageTag=f'v{index:03}')


def test_backfill_restart_results_filters_and_deleted_source(emulator):
    _, endpoint, _ = emulator()
    source = client(endpoint)
    west = client(endpoint, 'us-west-2')
    populate(source, 'team/app', 37)
    populate(source, 'team/gone', 1)
    populate(source, 'other', 1)
    destination, = configure(source)
    job = start(source, destination)
    fails('ReplicationBackfillInProgressException', source.start_replication_backfill, destination=destination)
    fails('ReplicationBackfillNotFoundException', west.describe_replication_backfill_results, replicationBackfillId=job)
    source.delete_repository(repositoryName='team/gone', force=True)
    emulator.stop()
    emulator()
    result = wait(source, job, maxResults=20)
    assert result['progress']['totalReplicationCount'] == 38
    assert result['progress']['completedReplicationCount'] == 37
    assert result['progress']['failedReplicationCount'] == 1
    assert result['progress']['failureCodes']
    assert result['endedAt'] >= result['startedAt']
    token = result['nextToken']
    tail = wait(source, job, maxResults=20, nextToken=token)
    assert len(result['results']) == 20 and len(tail['results']) == 18 and 'nextToken' not in tail
    fails('InvalidParameterException', source.describe_replication_backfill_results,
          replicationBackfillId=job, resultStatusFilter='FAILED', nextToken=token)
    failed = wait(source, job, resultStatusFilter='FAILED')['results']
    assert len(failed) == 1 and failed[0]['repositoryName'] == 'team/gone' and failed[0]['failureCode']
    assert len(wait(source, job, resultStatusFilter='COMPLETE')['results']) == 37
    assert [r['repositoryName'] for r in west.describe_repositories()['repositories']] == ['team/app']
    assert {i['imageTag'] for i in west.list_images(repositoryName='team/app')['imageIds']} == {f'v{i:03}' for i in range(37)}
    fails('ReplicationBackfillInvalidStatusException', source.stop_replication_backfill, replicationBackfillId=job)


def test_stop_preserves_copied_images_and_expires_history(emulator):
    _, endpoint, database = emulator()
    api = client(endpoint)
    populate(api, 'team/app', 90)
    destination, = configure(api)
    job = start(api, destination)
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        state = api.describe_replication_backfill_results(replicationBackfillId=job)
        if state.get('progress', {}).get('completedReplicationCount', 0):
            break
        time.sleep(.05)
    assert state['status'] == 'IN_PROGRESS' and 'results' not in state
    assert api.stop_replication_backfill(replicationBackfillId=job)['status'] == 'STOPPING'
    stopped = wait(api, job, 'STOPPED')
    copied = len(client(endpoint, 'us-west-2').list_images(repositoryName='team/app')['imageIds'])
    assert 0 < copied == len(stopped['results']) == stopped['progress']['completedReplicationCount'] < 90
    with sqlite3.connect(database) as db:
        db.execute("UPDATE ecr_backfills SET document=json_set(document,'$.endedAt',?) WHERE id=?",
                   (time.time()-91*86400, job))
    second = start(api, destination)
    api.stop_replication_backfill(replicationBackfillId=second)
    wait(api, second, 'STOPPED')
    assert [b['replicationBackfillId'] for b in api.list_replication_backfills()['backfills']] == [second]


def test_failure_threshold_and_registry_limits(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    populate(api, 'team/deleted', 110)
    regions = ['us-west-1', 'us-west-2', 'us-east-2', 'eu-west-1', 'eu-west-2', 'eu-west-3',
               'eu-central-1', 'ap-south-1', 'ap-east-1', 'ap-northeast-1', 'ap-northeast-2']
    fails('InvalidParameterException', api.start_replication_backfill, destination=rule(regions[0])['destinations'][0])
    destinations = configure(api, regions)
    jobs = [start(api, d) for d in destinations[:10]]
    fails('LimitExceededException', api.start_replication_backfill, destination=destinations[-1])
    api.delete_repository(repositoryName='team/deleted', force=True)
    for job in jobs[1:]:
        api.stop_replication_backfill(replicationBackfillId=job)
    first = api.list_replication_backfills(maxResults=4)
    rest = api.list_replication_backfills(nextToken=first['nextToken'])
    assert {item['replicationBackfillId'] for item in first['backfills'] + rest['backfills']} == set(jobs)
    assert len(first['backfills']) == 4 and 'nextToken' not in rest
    result = wait(api, jobs[0], 'FAILED')
    assert result['failureCode'] and result['progress']['failedReplicationCount'] == 100
    assert len(result['results']) == 100


def test_terminal_event_and_concurrent_retag(emulator):
    import json
    from test_eventbridge import client as events_client, rule as event_rule
    from test_sns import client as service, queue, messages

    _, endpoint, _ = emulator()
    api = client(endpoint)
    events = events_client(endpoint)
    sqs = service(endpoint, 'sqs')
    url, arn = queue(sqs, 'backfills')
    event_rule(events, 'finished', pattern={'source': ['aws.ecr'], 'detail-type': ['ECR Replication Backfill']})
    events.put_targets(Rule='finished', Targets=[{'Id': 'queue', 'Arn': arn}])
    name = 'team/app'
    populate(api, name, 2)
    destination, = configure(api)
    job = start(api, destination)
    new = manifest(api, name, b'{"new":true}')
    api.put_image(repositoryName=name, imageManifest=new, imageTag='v000')
    result = wait(api, job)
    west = client(endpoint, 'us-west-2')
    assert west.batch_get_image(repositoryName=name, imageIds=[{'imageTag': 'v000'}])['images'][0]['imageManifest'] == new
    assert result['progress']['failedReplicationCount'] == 1
    received = messages(sqs, url, wait=5)
    assert len(received) == 1
    event = json.loads(received[0]['Body'])
    assert event['source'] == 'aws.ecr' and event['detail-type'] == 'ECR Replication Backfill'
    detail = event['detail']
    assert detail['replication-backfill-id'] == job and detail['status'] == 'COMPLETE'
    assert detail['destination'] == {'region': 'us-west-2', 'registry-id': '000000000000'}
    assert detail['progress']['number-of-replications'] == 2
    assert detail['progress']['number-of-replications-failed'] == 1
    assert detail['progress']['number-of-replications-completed'] == 1


def test_crash_after_committed_batch_resumes_without_replaying_tags(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    name = 'team/app'
    populate(api, name, 95)
    destination, = configure(api)
    job = start(api, destination)
    deadline = time.monotonic() + 12
    while time.monotonic() < deadline:
        state = api.describe_replication_backfill_results(replicationBackfillId=job)
        if state.get('progress', {}).get('completedReplicationCount', 0):
            break
        time.sleep(.05)
    assert state['status'] == 'IN_PROGRESS' and state['progress']['completedReplicationCount'] > 0
    west = client(endpoint, 'us-west-2')
    # A destination-only tag removal must not be undone by replaying a committed batch.
    west.batch_delete_image(repositoryName=name, imageIds=[{'imageTag': 'v000'}])
    process.kill()
    process.wait(timeout=10)
    emulator()
    result = wait(api, job)
    assert len(result['results']) == result['progress']['completedReplicationCount'] == 95
    assert {i['imageTag'] for i in west.list_images(repositoryName=name)['imageIds']} == {f'v{i:03}' for i in range(1, 95)}
