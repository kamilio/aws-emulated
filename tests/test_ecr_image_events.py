import os
from datetime import datetime

from test_ecr import MEDIA, fails, manifest, sha
from test_s3_eventbridge import listen, received
from test_sns import client, messages


def image_event(sqs, url, repository, digest, action):
    event = received(sqs, url)
    assert event['version'] == '0'
    assert event['id']
    assert datetime.fromisoformat(event['time'].replace('Z', '+00:00')).tzinfo
    assert event['source'] == 'aws.ecr'
    assert event['detail-type'] == 'ECR Image Action'
    assert event['account'] == '000000000000'
    assert event['region'] == 'us-east-1'
    assert event['resources'] == []
    assert event['detail']['result'] == 'SUCCESS'
    assert event['detail']['repository-name'] == repository
    assert event['detail']['image-digest'] == digest
    assert event['detail']['action-type'] == action
    return event


def test_put_and_batch_delete_image_events(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_ECR_BINARY'))
    ecr, events, sqs = [client(endpoint, service) for service in ['ecr', 'events', 'sqs']]
    name = 'image-events'
    ecr.create_repository(repositoryName=name)
    url = listen(events, sqs, 'images', {
        'source': ['aws.ecr'], 'detail-type': ['ECR Image Action'],
    })
    text = manifest(ecr, name)
    digest = sha(text.encode())
    ecr.put_image(repositoryName=name, imageManifest=text, imageTag='latest')
    pushed = image_event(sqs, url, name, digest, 'PUSH')
    assert pushed['detail']['image-tag'] == 'latest'
    deleted = ecr.batch_delete_image(repositoryName=name, imageIds=[
        {'imageTag': 'latest'}, {'imageTag': 'missing'},
    ])
    assert deleted['imageIds'] == [{'imageDigest': digest, 'imageTag': 'latest'}]
    assert deleted['failures'][0]['failureCode'] == 'ImageNotFound'
    event = image_event(sqs, url, name, digest, 'DELETE')
    assert event['detail']['image-tag'] == 'latest'
    assert event['id'] != pushed['id']
    assert messages(sqs, url, wait=1) == []


def test_archive_and_restore_image_events(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_ECR_BINARY'))
    ecr, events, sqs = [client(endpoint, service) for service in ['ecr', 'events', 'sqs']]
    name = 'storage-events'
    ecr.create_repository(repositoryName=name)
    text = manifest(ecr, name)
    digest = sha(text.encode())
    ecr.put_image(repositoryName=name, imageManifest=text, imageTag='latest')
    url = listen(events, sqs, 'storage', {
        'source': ['aws.ecr'], 'detail-type': ['ECR Image Action'],
        'detail': {'action-type': ['UPDATE_STORAGE_CLASS']},
    })
    notifications = []
    for storage, status in [('ARCHIVE', 'ARCHIVED'), ('STANDARD', 'ACTIVE')]:
        result = ecr.update_image_storage_class(
            repositoryName=name, imageId={'imageDigest': digest}, targetStorageClass=storage,
        )
        assert result['imageStatus'] == status
        event = image_event(sqs, url, name, digest, 'UPDATE_STORAGE_CLASS')
        notifications.append(event)
        detail = event['detail']
        assert detail['target-storage-class'] == storage
        assert detail['manifest-media-type'] == MEDIA
        assert detail['artifact-media-type'] == 'application/vnd.oci.image.config.v1+json'
        if storage == 'STANDARD':
            activated = datetime.fromisoformat(detail['last-activated-at'].replace('Z', '+00:00'))
            described = ecr.describe_images(
                repositoryName=name, imageIds=[{'imageDigest': digest}],
            )['imageDetails'][0]
            assert abs((activated - described['lastActivatedAt']).total_seconds()) < 1
        else:
            assert 'last-activated-at' not in detail
        fails('ImageStorageClassUpdateNotSupportedException', ecr.update_image_storage_class,
              repositoryName=name, imageId={'imageDigest': digest}, targetStorageClass=storage)
        assert messages(sqs, url, wait=1) == []
    assert len({event['id'] for event in notifications}) == 2


def test_failed_image_mutations_emit_no_image_events(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_ECR_BINARY'))
    ecr, events, sqs = [client(endpoint, service) for service in ['ecr', 'events', 'sqs']]
    name = 'failed-events'
    ecr.create_repository(repositoryName=name, imageTagMutability='IMMUTABLE')
    text = manifest(ecr, name)
    ecr.put_image(repositoryName=name, imageManifest=text, imageTag='latest')
    url = listen(events, sqs, 'failures', {
        'source': ['aws.ecr'], 'detail-type': ['ECR Image Action'],
    })
    fails('ImageAlreadyExistsException', ecr.put_image,
          repositoryName=name, imageManifest=text, imageTag='latest')
    changed = manifest(ecr, name, b'{"version":2}')
    fails('ImageTagAlreadyExistsException', ecr.put_image,
          repositoryName=name, imageManifest=changed, imageTag='latest')
    fails('RepositoryNotFoundException', ecr.put_image,
          repositoryName='absent', imageManifest=text, imageTag='latest')
    missing = ecr.batch_delete_image(repositoryName=name, imageIds=[{'imageTag': 'absent'}])
    assert missing['imageIds'] == []
    assert missing['failures'][0]['failureCode'] == 'ImageNotFound'
    fails('ImageNotFoundException', ecr.update_image_storage_class,
          repositoryName=name, imageId={'imageTag': 'absent'}, targetStorageClass='ARCHIVE')
    assert messages(sqs, url, wait=1) == []


def test_image_event_filters_and_scope(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_ECR_BINARY'))
    ecr, events, sqs = [client(endpoint, service) for service in ['ecr', 'events', 'sqs']]
    url = listen(events, sqs, 'filtered', {
        'source': ['aws.ecr'], 'detail-type': ['ECR Image Action'],
        'detail': {'repository-name': ['selected'], 'action-type': ['PUSH'],
                   'image-tag': ['release'], 'result': ['SUCCESS']},
    })
    west_sqs = client(endpoint, 'sqs', region='us-west-2')
    west_url = listen(client(endpoint, 'events', region='us-west-2'), west_sqs,
                      'images', {'source': ['aws.ecr']})
    other_sqs = client(endpoint, 'sqs', account='123456789012')
    other_url = listen(client(endpoint, 'events', account='123456789012'), other_sqs,
                       'images', {'source': ['aws.ecr']})
    for name in ['ignored', 'selected']:
        ecr.create_repository(repositoryName=name)
        text = manifest(ecr, name)
        ecr.put_image(repositoryName=name, imageManifest=text, imageTag='dev')
        ecr.put_image(repositoryName=name, imageManifest=text, imageTag='release')
    event = image_event(sqs, url, 'selected', sha(text.encode()), 'PUSH')
    assert event['detail']['image-tag'] == 'release'
    ecr.batch_delete_image(repositoryName='selected', imageIds=[{'imageTag': 'release'}])
    assert messages(sqs, url, wait=1) == []
    assert messages(west_sqs, west_url, wait=1) == []
    assert messages(other_sqs, other_url, wait=1) == []


def test_registry_manifest_writes_publish_once_per_change(emulator):
    import requests
    from test_ecr import auth

    _, endpoint, _ = emulator()
    ecr, events, sqs = [client(endpoint, service) for service in ['ecr', 'events', 'sqs']]
    name = 'registry-events'
    ecr.create_repository(repositoryName=name)
    url = listen(events, sqs, 'registry-actions', {
        'source': ['aws.ecr'], 'detail-type': ['ECR Image Action']})
    path = endpoint + '/v2/000000000000/us-east-1/' + name + '/manifests/stable'
    headers = {**auth(ecr), 'Content-Type': MEDIA}
    body = manifest(ecr, name)
    digest = sha(body.encode())
    assert requests.put(path, headers=headers, data=body, timeout=5).status_code == 201
    assert image_event(sqs, url, name, digest, 'PUSH')['detail']['image-tag'] == 'stable'
    assert requests.put(path, headers=headers, data=body, timeout=5).status_code == 201
    assert requests.head(path, headers=headers, timeout=5).status_code == 200
    assert messages(sqs, url, wait=1) == []
    assert requests.delete(path, headers=headers, timeout=5).status_code == 202
    assert image_event(sqs, url, name, digest, 'DELETE')['detail']['image-tag'] == 'stable'
