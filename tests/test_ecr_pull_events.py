import sqlite3
from datetime import datetime

import pytest
from test_ecr import client, sha
from test_ecr_pull_cache import rule
from test_ecr_pull_refresh import publish, pull
from test_s3_eventbridge import listen, received
from test_sns import messages


@pytest.fixture
def pull_events(emulator):
    _, endpoint, database = emulator()
    source = client(endpoint, 'eu-west-1')
    target = client(endpoint)
    source.create_repository(repositoryName='team/app')
    rule(target, upstream='team')
    sqs = client(endpoint, service='sqs')
    events = client(endpoint, service='events')
    url = listen(events, sqs, 'pull-events', {
        'source': ['aws.ecr'], 'detail-type': ['ECR Pull Through Cache Action']})
    return source, target, database, sqs, url


def event(sqs, url, status, repository='cache/app'):
    result = received(sqs, url)
    assert result['version'] == '0'
    assert result['id']
    assert datetime.fromisoformat(result['time'].replace('Z', '+00:00')).tzinfo is not None
    assert result['source'] == 'aws.ecr'
    assert result['detail-type'] == 'ECR Pull Through Cache Action'
    assert result['account'] == '000000000000'
    assert result['region'] == 'us-east-1'
    assert result['resources'] == [
        f'arn:aws:ecr:us-east-1:000000000000:repository/{repository}']
    detail = result['detail']
    assert detail['rule-version'] == '1'
    assert detail['sync-status'] == status
    assert detail['repository-name'] == repository
    assert detail['ecr-repository-prefix'] == 'cache'
    assert detail['upstream-registry-url'] == '000000000000.dkr.ecr.eu-west-1.amazonaws.com'
    return detail


def test_cold_tag_import_and_expired_refresh_emit_success_but_fresh_hits_are_silent(pull_events):
    source, target, database, sqs, url = pull_events
    original = publish(source, b'{"version":1}')
    pull(target, original)
    detail = event(sqs, url, 'SUCCESS')
    assert detail['image-tag'] == 'latest'
    assert detail['image-digest'] == sha(original.encode())
    updated = publish(source, b'{"version":2}')
    pull(target, original)
    assert messages(sqs, url, wait=1) == []
    with sqlite3.connect(database) as db:
        db.execute('UPDATE ecr_pull_cache SET checked=0')
    pull(target, updated)
    detail = event(sqs, url, 'SUCCESS')
    assert detail['image-tag'] == 'latest'
    assert detail['image-digest'] == sha(updated.encode())
    pull(target, updated)
    assert messages(sqs, url, wait=1) == []


def test_failed_refresh_emits_failure_while_serving_stale_image(pull_events):
    source, target, database, sqs, url = pull_events
    original = publish(source, b'{"version":1}')
    pull(target, original)
    event(sqs, url, 'SUCCESS')
    source.batch_delete_image(repositoryName='team/app', imageIds=[{'imageTag': 'latest'}])
    with sqlite3.connect(database) as db:
        db.execute('UPDATE ecr_pull_cache SET checked=0')
    pull(target, original)
    detail = event(sqs, url, 'FAILURE')
    assert detail['image-tag'] == 'latest'
    assert messages(sqs, url, wait=1) == []


@pytest.mark.parametrize('repository,identifier', [
    ('cache/absent', {'imageTag': 'latest'}),
    ('cache/app', {'imageTag': 'absent'}),
    ('cache/app', {'imageDigest': sha(b'absent')}),
])
def test_cold_miss_emits_failure_without_creating_repository(pull_events, repository, identifier):
    _, target, _, sqs, url = pull_events
    result = target.batch_get_image(repositoryName=repository, imageIds=[identifier])
    assert result['images'] == []
    failure, = result['failures']
    assert failure['imageId'] == identifier
    assert failure['failureCode'] == 'ImageNotFound'
    assert target.describe_repositories()['repositories'] == []
    detail = event(sqs, url, 'FAILURE', repository)
    if 'imageTag' in identifier:
        assert detail['image-tag'] == identifier['imageTag']
    else:
        assert detail['image-digest'] == identifier['imageDigest']
        assert 'image-tag' not in detail
    assert messages(sqs, url, wait=1) == []


def test_digest_import_emits_success_without_source_tag_and_cached_pull_is_silent(pull_events):
    source, target, _, sqs, url = pull_events
    body = publish(source, b'{"version":1}')
    identifier = {'imageDigest': sha(body.encode())}
    for imported in [True, False]:
        result = target.batch_get_image(repositoryName='cache/app', imageIds=[identifier])
        assert result['failures'] == []
        image, = result['images']
        assert image['imageManifest'] == body
        assert image['imageId'] == identifier
        if imported:
            detail = event(sqs, url, 'SUCCESS')
            assert detail['image-digest'] == identifier['imageDigest']
            assert 'image-tag' not in detail
        assert messages(sqs, url, wait=1) == []
