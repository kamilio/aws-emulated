import sqlite3
import time

import pytest
from test_ecr import client, fails, manifest, sha
from test_ecr_pull_through import start


@pytest.fixture
def cache(emulator):
    _, endpoint, database = start(emulator)
    source = client(endpoint, region='eu-west-1')
    api = client(endpoint)
    source.create_repository(repositoryName='team/app')
    api.create_pull_through_cache_rule(
        ecrRepositoryPrefix='cache', upstreamRegistry='ecr',
        upstreamRegistryUrl='000000000000.dkr.ecr.eu-west-1.amazonaws.com',
        upstreamRepositoryPrefix='team',
        customRoleArn='arn:aws:iam::000000000000:role/puller')
    return source, api, database


def publish(source, data):
    body = manifest(source, 'team/app', data)
    source.put_image(repositoryName='team/app', imageTag='latest', imageManifest=body)
    return body


def pull(api, body):
    response = api.batch_get_image(
        repositoryName='cache/app', imageIds=[{'imageTag': 'latest'}])
    assert response['failures'] == []
    image, = response['images']
    assert image['imageManifest'] == body
    assert image['imageId'] == {'imageTag': 'latest', 'imageDigest': sha(body.encode())}


def test_cache_is_fresh_for_24_hours_and_refreshes_after_restart(cache, emulator):
    source, api, database = cache
    original = publish(source, b'{"version":1}')
    pull(api, original)
    updated = publish(source, b'{"version":2}')
    with sqlite3.connect(database) as db:
        checked, = db.execute('SELECT checked FROM ecr_pull_cache').fetchone()
        assert 0 <= time.time() - checked < 60
        db.execute('UPDATE ecr_pull_cache SET checked=?', (time.time() - 23 * 3600,))
    pull(api, original)
    emulator.stop()
    start(emulator)
    pull(api, original)
    with sqlite3.connect(database) as db:
        db.execute('UPDATE ecr_pull_cache SET checked=0')
    pull(api, updated)
    with sqlite3.connect(database) as db:
        checked, = db.execute('SELECT checked FROM ecr_pull_cache').fetchone()
        assert 0 <= time.time() - checked < 60
    emulator.stop()
    start(emulator)
    pull(api, updated)


def test_immutable_cached_tag_keeps_original_after_expiry(cache, emulator):
    source, api, database = cache
    api.create_repository(repositoryName='cache/app', imageTagMutability='IMMUTABLE')
    original = publish(source, b'{"version":1}')
    pull(api, original)
    publish(source, b'{"version":2}')
    with sqlite3.connect(database) as db:
        db.execute('UPDATE ecr_pull_cache SET checked=0')
    pull(api, original)
    emulator.stop()
    start(emulator)
    pull(api, original)
    assert api.list_images(repositoryName='cache/app')['imageIds'] == [
        {'imageTag': 'latest', 'imageDigest': sha(original.encode())}]


@pytest.mark.parametrize('remove_repository', [False, True])
def test_expired_cache_survives_missing_upstream(cache, emulator, remove_repository):
    source, api, database = cache
    original = publish(source, b'{"version":1}')
    pull(api, original)
    if remove_repository:
        source.delete_repository(repositoryName='team/app', force=True)
    else:
        source.batch_delete_image(repositoryName='team/app', imageIds=[{'imageTag': 'latest'}])
    with sqlite3.connect(database) as db:
        db.execute('UPDATE ecr_pull_cache SET checked=0')
    pull(api, original)
    emulator.stop()
    start(emulator)
    pull(api, original)


def test_cold_cache_metadata_failure_rolls_back_import(cache, emulator):
    source, api, database = cache
    body = publish(source, b'{"version":1}')
    with sqlite3.connect(database) as db:
        db.execute('''CREATE TRIGGER fail_cache BEFORE INSERT ON ecr_pull_cache
                      BEGIN SELECT RAISE(ABORT, 'cache metadata failed'); END''')
    fails('InternalError', api.batch_get_image,
          repositoryName='cache/app', imageIds=[{'imageTag': 'latest'}])
    assert api.describe_repositories()['repositories'] == []
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM ecr_pull_cache').fetchone() == (0,)
        db.execute('DROP TRIGGER fail_cache')
    emulator.stop()
    start(emulator)
    assert api.describe_repositories()['repositories'] == []
    pull(api, body)


def test_refresh_metadata_failure_keeps_original_tag_and_images(cache, emulator):
    source, api, database = cache
    original = publish(source, b'{"version":1}')
    pull(api, original)
    updated = publish(source, b'{"version":2}')
    with sqlite3.connect(database) as db:
        db.execute('UPDATE ecr_pull_cache SET checked=0')
        db.execute('''CREATE TRIGGER fail_cache BEFORE INSERT ON ecr_pull_cache
                      BEGIN SELECT RAISE(ABORT, 'cache metadata failed'); END''')
    pull(api, original)
    assert api.list_images(repositoryName='cache/app')['imageIds'] == [
        {'imageTag': 'latest', 'imageDigest': sha(original.encode())}]
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT checked FROM ecr_pull_cache').fetchone() == (0,)
    emulator.stop()
    start(emulator)
    pull(api, original)
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER fail_cache')
    pull(api, updated)


def test_direct_push_replaces_managed_tag(cache):
    source, api, database = cache
    pull(api, publish(source, b'{"version":1}'))
    local = manifest(api, 'cache/app', b'{"version":"local"}')
    api.put_image(repositoryName='cache/app', imageTag='latest', imageManifest=local)
    publish(source, b'{"version":2}')
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM ecr_pull_cache').fetchone()[0] == 0
    pull(api, local)


def test_concurrent_cold_pulls_share_one_cached_tag(cache):
    from concurrent.futures import ThreadPoolExecutor

    source, api, database = cache
    body = publish(source, b'{"version":1}')
    with ThreadPoolExecutor(max_workers=8) as workers:
        list(workers.map(lambda _: pull(api, body), range(16)))
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM ecr_pull_cache').fetchone()[0] == 1
    assert len(api.describe_images(repositoryName='cache/app')['imageDetails']) == 1
    assert source.describe_image_replication_status(
        repositoryName='team/app', imageId={'imageTag': 'latest'})['replicationStatuses'] == []
