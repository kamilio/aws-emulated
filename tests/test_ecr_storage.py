import json
import sqlite3
import time

from test_ecr import INDEX, MEDIA, client, fails, sha
from test_ecr_lifecycle import evaluated, image, policy, rule, start, wait


def preview(api, name, *rules):
    request = {'repositoryName': name}
    if rules:
        request['lifecyclePolicyText'] = json.dumps({'rules': rules})
    assert api.start_lifecycle_policy_preview(**request)['status'] == 'IN_PROGRESS'
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        result = api.get_lifecycle_policy_preview(repositoryName=name)
        if result['status'] == 'COMPLETE':
            return result
        time.sleep(.05)
    raise AssertionError(result)


def change(api, name, digest, storage):
    return api.update_image_storage_class(repositoryName=name, imageId={'imageDigest': digest},
                                          targetStorageClass=storage)['imageStatus']


def test_preview_priority_and_snapshot_survive_expiration(emulator):
    _, endpoint, db = start(emulator)
    api = client(endpoint)
    name = 'priority'
    api.create_repository(repositoryName=name)
    fails('LifecyclePolicyPreviewNotFoundException', api.get_lifecycle_policy_preview, repositoryName=name)
    fails('LifecyclePolicyNotFoundException', api.start_lifecycle_policy_preview, repositoryName=name)
    protected, _ = image(api, db, name, 1, ['prod-v1'], 80)
    old, _ = image(api, db, name, 2, ['dev'], 50)
    bare, _ = image(api, db, name, 3, [], 45)
    recent, _ = image(api, db, name, 4, ['latest'], 2)
    rules = [rule(priority=2, count=30, days=True), rule(status='tagged', prefixes=['prod'])]
    result = preview(api, name, *rules)
    assert result['summary']['expiringImageTotalCount'] == 2
    assert {item['imageDigest'] for item in result['previewResults']} == {bare, old}
    assert all(item['appliedRulePriority'] == 2 and item['action']['type'] == 'EXPIRE'
               for item in result['previewResults'])
    wait(api, name, [protected, old, bare, recent])
    fails('LifecyclePolicyNotFoundException', api.get_lifecycle_policy, repositoryName=name)
    get = api.get_lifecycle_policy_preview
    first = get(repositoryName=name, maxResults=1)
    fails('InvalidParameterException', get, repositoryName=name, nextToken=first['nextToken'], filter={'tagStatus': 'UNTAGGED'})
    fails('InvalidParameterException', get, repositoryName=name, maxResults=1, imageIds=[{'imageTag': 'dev'}])
    policy(api, name, *rules)
    wait(api, name, [protected, recent])
    emulator.stop()
    start(emulator)
    second = get(repositoryName=name, nextToken=first['nextToken'])
    assert first['previewResults'] + second['previewResults'] == result['previewResults']
    assert get(repositoryName=name, imageIds=[{'imageTag': 'dev'}])['previewResults'][0]['imageDigest'] == old
    assert get(repositoryName=name, filter={'tagStatus': 'UNTAGGED'})['previewResults'][0]['imageDigest'] == bare
    assert preview(api, name)['previewResults'] == []
    fails('InvalidParameterException', get, repositoryName=name, nextToken=first['nextToken'])


def test_archive_restore_and_transition_age(emulator):
    _, endpoint, db = start(emulator)
    api = client(endpoint)
    name = 'storage'
    api.create_repository(repositoryName=name)
    old, body = image(api, db, name, 1, ['old'], 40)
    active, _ = image(api, db, name, 2, ['new'], 1)
    archive = rule(count=30, days=True)
    archive['action'] = {'type': 'transition', 'targetStorageClass': 'archive'}
    expire = rule(priority=2, count=90, days=True)
    expire['selection'].update(storageClass='archive', countType='sinceImageTransitioned')
    invalid = json.loads(json.dumps(expire))
    invalid['selection']['countNumber'] = 89
    fails('InvalidParameterException', api.put_lifecycle_policy, repositoryName=name,
          lifecyclePolicyText=json.dumps({'rules': [invalid]}))
    result = preview(api, name, archive, expire)
    assert result['summary']['transitioningImageTotalCounts'] == [{'targetStorageClass': 'ARCHIVE', 'imageTotalCount': 1}]
    assert result['previewResults'][0]['action'] == {'type': 'TRANSITION', 'targetStorageClass': 'ARCHIVE'}
    policy(api, name, archive, expire)
    wait(api, name, [active])
    emulator.stop()
    start(emulator)
    details = api.describe_images(repositoryName=name, filter={'imageStatus': 'ARCHIVED'})['imageDetails']
    assert len(details) == 1 and details[0]['imageDigest'] == old and details[0]['lastArchivedAt']
    assert len(api.list_images(repositoryName=name, filter={'imageStatus': 'ANY'})['imageIds']) == 2
    assert api.list_images(repositoryName=name)['imageIds'] == [{'imageDigest': active, 'imageTag': 'new'}]
    request = dict(repositoryName=name, imageIds=[{'imageTag': 'old'}])
    assert api.batch_get_image(**request)['failures'][0]['failureCode'] == 'ImageInaccessible'
    assert change(api, name, old, 'STANDARD') == 'ACTIVE'
    stamp = evaluated(api, name)
    evaluated(api, name, stamp)
    assert api.describe_images(**request)['imageDetails'][0]['lastActivatedAt']
    assert api.batch_get_image(**request)['images'][0]['imageManifest'] == body
    assert change(api, name, old, 'ARCHIVE') == 'ARCHIVED'
    with sqlite3.connect(db) as connection:
        connection.execute('UPDATE ecr_storage SET archived=? WHERE digest=?', (time.time()-91*86400, old))
    evaluated(api, name, evaluated(api, name))
    assert api.list_images(repositoryName=name, filter={'imageStatus': 'ARCHIVED'})['imageIds'] == []


def test_index_protects_child_and_restore_replicates(emulator):
    _, endpoint, db = start(emulator)
    api = client(endpoint)
    name = 'team/app'
    api.create_repository(repositoryName=name)
    child, text = image(api, db, name, 1, [], 10)
    index = json.dumps({'schemaVersion': 2, 'mediaType': INDEX,
                        'manifests': [{'digest': child, 'size': len(text), 'mediaType': MEDIA}]})
    api.put_image(repositoryName=name, imageManifest=index, imageTag='multi')
    assert preview(api, name, rule(status='untagged', days=True))['previewResults'] == []
    fails('ImageStorageClassUpdateNotSupportedException', api.update_image_storage_class,
          repositoryName=name, imageId={'imageDigest': child}, targetStorageClass='ARCHIVE')
    digest = sha(index.encode())
    assert change(api, name, digest, 'ARCHIVE') == 'ARCHIVED'
    from test_ecr_replication import rule as destination
    api.put_replication_configuration(replicationConfiguration={'rules': [destination('us-west-2')]})
    assert change(api, name, digest, 'STANDARD') == 'ACTIVE'
    west = client(endpoint, 'us-west-2')
    assert west.batch_get_image(repositoryName=name, imageIds=[{'imageTag': 'multi'}])['images'][0]['imageManifest'] == index
