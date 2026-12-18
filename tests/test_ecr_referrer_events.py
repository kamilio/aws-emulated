import json
from datetime import datetime

import pytest

from test_ecr import MEDIA, manifest, sha
from test_s3_eventbridge import listen, received
from test_sns import client, messages


@pytest.mark.parametrize('explicit_artifact_type', [True, False])
def test_archive_and_restore_referrer_events(emulator, explicit_artifact_type):
    _, endpoint, _ = emulator()
    ecr, events, sqs = [client(endpoint, service) for service in ['ecr', 'events', 'sqs']]
    name = 'referrer-storage-events'
    ecr.create_repository(repositoryName=name)
    subject = manifest(ecr, name)
    subject_digest = sha(subject.encode())
    ecr.put_image(repositoryName=name, imageManifest=subject, imageTag='subject')
    artifact = json.loads(subject)
    artifact['subject'] = {
        'digest': subject_digest, 'mediaType': MEDIA, 'size': len(subject.encode()),
    }
    if explicit_artifact_type:
        artifact['artifactType'] = 'text/sbom+json'
    else:
        artifact['config']['mediaType'] = 'text/sbom+json'
    body = json.dumps(artifact)
    digest = sha(body.encode())
    ecr.put_image(repositoryName=name, imageManifest=body, imageTag='sbom')
    url = listen(events, sqs, 'referrer-storage', {
        'source': ['aws.ecr'], 'detail-type': ['ECR Referrer Action'],
        'detail': {'action-type': ['UPDATE_STORAGE_CLASS']},
    })
    image_url = listen(events, sqs, 'image-storage', {
        'source': ['aws.ecr'], 'detail-type': ['ECR Image Action'],
        'detail': {'action-type': ['UPDATE_STORAGE_CLASS']},
    })
    notifications = []
    for storage, status in [('ARCHIVE', 'ARCHIVED'), ('STANDARD', 'ACTIVE')]:
        result = ecr.update_image_storage_class(
            repositoryName=name, imageId={'imageDigest': digest}, targetStorageClass=storage,
        )
        assert result['imageStatus'] == status
        event = received(sqs, url)
        notifications.append(event)
        assert event['version'] == '0'
        assert event['id']
        assert datetime.fromisoformat(event['time'].replace('Z', '+00:00')).tzinfo
        assert event['source'] == 'aws.ecr'
        assert event['detail-type'] == 'ECR Referrer Action'
        assert event['account'] == '000000000000'
        assert event['region'] == 'us-east-1'
        assert event['resources'] == []
        detail = event['detail']
        assert detail['result'] == 'SUCCESS'
        assert detail['action-type'] == 'UPDATE_STORAGE_CLASS'
        assert detail['target-storage-class'] == storage
        assert detail['repository-name'] == name
        assert detail['image-digest'] == digest
        assert detail['manifest-media-type'] == MEDIA
        assert detail['artifact-media-type'] == 'text/sbom+json'
        refs = ecr.list_image_referrers(
            repositoryName=name, subjectId={'imageDigest': subject_digest},
            filter={'artifactStatus': status},
        )['referrers']
        assert len(refs) == 1
        assert refs[0]['digest'] == digest
        assert refs[0]['artifactStatus'] == status
        if storage == 'STANDARD':
            activated = datetime.fromisoformat(detail['last-activated-at'].replace('Z', '+00:00'))
            described = ecr.describe_images(
                repositoryName=name, imageIds=[{'imageDigest': digest}],
            )['imageDetails'][0]
            assert abs((activated - described['lastActivatedAt']).total_seconds()) < 1
        else:
            assert 'last-activated-at' not in detail
        described_subject = ecr.describe_images(
            repositoryName=name, imageIds=[{'imageDigest': subject_digest}],
        )['imageDetails'][0]
        assert described_subject['imageStatus'] == 'ACTIVE'
        assert ecr.batch_get_image(
            repositoryName=name, imageIds=[{'imageDigest': subject_digest}],
        )['images'][0]['imageManifest'] == subject
        assert messages(sqs, url, wait=1) == []
        assert messages(sqs, image_url, wait=1) == []
    assert len({event['id'] for event in notifications}) == 2


@pytest.mark.parametrize('restore_subject', [False, True])
def test_pending_artifact_rechecks_subject_after_restart(emulator, restore_subject):
    import sqlite3
    from test_ecr_lifecycle import wait

    process, endpoint, database = emulator()
    api, events, sqs = [client(endpoint, service) for service in ['ecr', 'events', 'sqs']]
    name = 'retry-artifacts'
    api.create_repository(repositoryName=name)
    body = manifest(api, name)
    subject = sha(body.encode())
    api.put_image(repositoryName=name, imageManifest=body, imageTag='base')
    refs = []
    for kind in ['blocked', 'independent']:
        document = json.loads(body)
        document['subject'] = {'digest': subject, 'mediaType': MEDIA, 'size': len(body.encode())}
        document['artifactType'] = 'application/example.' + kind
        artifact = json.dumps(document)
        api.put_image(repositoryName=name, imageManifest=artifact)
        refs.append(sha(artifact.encode()))
    url = listen(events, sqs, 'referrer-retry', {'source': ['aws.ecr'], 'detail-type': ['ECR Referrer Action']})
    with sqlite3.connect(database) as db:
        db.execute("""CREATE TRIGGER block_one BEFORE INSERT ON eventbridge_deliveries
            WHEN json_extract(NEW.event,'$.detail.artifact-media-type')='application/example.blocked'
            BEGIN SELECT RAISE(ABORT,'test failure'); END""")
    request = dict(repositoryName=name, imageId={'imageDigest': subject})
    api.update_image_storage_class(**request, targetStorageClass='ARCHIVE')
    wait(api, name, [refs[0]])
    assert received(sqs, url)['detail']['image-digest'] == refs[1]
    process.kill()
    process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT digest FROM ecr_pending_artifacts').fetchall() == [(refs[0],)]
        db.execute('DROP TRIGGER block_one')
        db.execute('UPDATE ecr_pending_artifacts SET due=due+3600')
    emulator()
    if restore_subject:
        api.update_image_storage_class(**request, targetStorageClass='STANDARD')
    with sqlite3.connect(database) as db:
        db.execute('UPDATE ecr_pending_artifacts SET due=0')
    from test_scheduler import wait as until

    def drained():
        with sqlite3.connect(database) as db:
            return not db.execute('SELECT 1 FROM ecr_pending_artifacts').fetchone()

    until(drained)
    if not restore_subject:
        assert received(sqs, url)['detail']['image-digest'] == refs[0]
    wait(api, name, [subject, refs[0]] if restore_subject else [])
    assert messages(sqs, url, wait=1) == []
