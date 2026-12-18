"""https://docs.aws.amazon.com/AmazonECR/latest/userguide/ecr-eventbridge.html"""

from datetime import datetime

from test_ecr import client, fails, manifest, sha
from test_ecr_replication import rule, start, status
from test_s3_eventbridge import listen, received
from test_sns import messages


def replication_event(sqs, url, digest, action, tag):
    event = received(sqs, url)
    assert event['version'] == '0'
    assert event['id']
    assert datetime.fromisoformat(event['time'].replace('Z', '+00:00')).tzinfo is not None
    assert event['source'] == 'aws.ecr'
    assert event['detail-type'] == 'ECR Replication Action'
    assert event['account'] == '000000000000'
    assert event['region'] == 'us-west-2'
    assert event['resources'] == (
        ['arn:aws:ecr:us-west-2:000000000000:repository/team/app']
        if action == 'REPLICATE' else [])
    assert event['detail'] == {
        'result': 'SUCCESS', 'repository-name': 'team/app',
        'image-digest': digest, 'source-account': '000000000000',
        'source-region': 'us-east-1', 'action-type': action, 'image-tag': tag,
    }
    return event['id']


def test_replication_and_opt_in_deletion_events_only_reach_destination(emulator):
    endpoint = start(emulator)
    source = client(endpoint)
    target = client(endpoint, 'us-west-2')
    listeners = {}
    pattern = {'source': ['aws.ecr'], 'detail-type': ['ECR Replication Action']}
    for region in ['us-east-1', 'us-west-2', 'eu-west-1']:
        sqs = client(endpoint, region, service='sqs')
        url = listen(client(endpoint, region, service='events'), sqs,
                     'replication-events', pattern)
        listeners[region] = sqs, url
    sqs, url = listeners['us-west-2']
    name = 'team/app'
    source.create_repository(repositoryName=name)
    source.put_replication_configuration(replicationConfiguration={'rules': [
        dict(rule('us-west-2'), deleteReplication={'enabled': True})]})
    body = manifest(source, name)
    digest = sha(body.encode())
    ids = []
    for tag in ['latest', 'keep']:
        source.put_image(repositoryName=name, imageTag=tag, imageManifest=body)
        assert status(source, tag)[0]['status'] == 'COMPLETE'
        assert target.batch_get_image(repositoryName=name, imageIds=[
            {'imageTag': tag}])['images'][0]['imageManifest'] == body
        ids.append(replication_event(sqs, url, digest, 'REPLICATE', tag))
        fails('ImageAlreadyExistsException', source.put_image,
              repositoryName=name, imageTag=tag, imageManifest=body)
        assert messages(sqs, url, wait=1) == []

    removed = source.batch_delete_image(repositoryName=name, imageIds=[{'imageTag': 'latest'}])
    assert removed['failures'] == []
    assert target.list_images(repositoryName=name)['imageIds'] == [
        {'imageDigest': digest, 'imageTag': 'keep'}]
    ids.append(replication_event(sqs, url, digest, 'REPLICATE_DELETE', 'latest'))
    removed = source.batch_delete_image(repositoryName=name, imageIds=[{'imageTag': 'latest'}])
    assert removed['failures'][0]['failureCode'] == 'ImageNotFound'
    assert messages(sqs, url, wait=1) == []

    removed = source.batch_delete_image(repositoryName=name, imageIds=[{'imageDigest': digest}])
    assert removed['failures'] == []
    assert target.list_images(repositoryName=name)['imageIds'] == []
    # AWS documents an empty image-tag for deletion by digest.
    ids.append(replication_event(sqs, url, digest, 'REPLICATE_DELETE', ''))
    removed = source.batch_delete_image(repositoryName=name, imageIds=[{'imageDigest': digest}])
    assert removed['failures'][0]['failureCode'] == 'ImageNotFound'
    assert len(set(ids)) == 4
    for sqs, url in listeners.values():
        assert messages(sqs, url, wait=1) == []


def test_last_tag_delete_and_destination_event_roll_back_together(emulator):
    import sqlite3

    _, endpoint, database = emulator()
    source = client(endpoint)
    target = client(endpoint, 'us-west-2')
    sqs = client(endpoint, 'us-west-2', service='sqs')
    url = listen(client(endpoint, 'us-west-2', service='events'), sqs, 'last-tag', {
        'source': ['aws.ecr'], 'detail-type': ['ECR Replication Action']})
    name = 'team/app'
    source.create_repository(repositoryName=name)
    source.put_replication_configuration(replicationConfiguration={'rules': [
        dict(rule('us-west-2'), deleteReplication={'enabled': True})]})
    body = manifest(source, name)
    digest = sha(body.encode())
    source.put_image(repositoryName=name, imageTag='last', imageManifest=body)
    replication_event(sqs, url, digest, 'REPLICATE', 'last')
    with sqlite3.connect(database) as db:
        db.execute("""CREATE TRIGGER fail_delete_event BEFORE INSERT ON eventbridge_deliveries
            WHEN json_extract(NEW.event,'$.detail.action-type')='REPLICATE_DELETE'
            BEGIN SELECT RAISE(ABORT,'unable to enqueue'); END""")
    request = dict(repositoryName=name, imageIds=[{'imageTag': 'last'}])
    fails('InternalError', source.batch_delete_image, **request)
    for api in (source, target):
        assert api.batch_get_image(**request)['images'][0]['imageManifest'] == body
    assert messages(sqs, url, wait=1) == []
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER fail_delete_event')
    assert source.batch_delete_image(**request)['failures'] == []
    replication_event(sqs, url, digest, 'REPLICATE_DELETE', 'last')
    assert target.list_images(repositoryName=name)['imageIds'] == []
