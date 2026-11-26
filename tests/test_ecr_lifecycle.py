import json
import os
import sqlite3
import time

import pytest
from test_ecr import client, fails, manifest, sha, INDEX
from botocore.exceptions import ClientError


def rule(priority=1, status='any', count=1, days=False, prefixes=None, patterns=None):
    selection = {'tagStatus':status, 'countType':'sinceImagePushed' if days else 'imageCountMoreThan', 'countNumber':count}
    if days: selection['countUnit'] = 'days'
    if prefixes is not None: selection['tagPrefixList'] = prefixes
    if patterns is not None: selection['tagPatternList'] = patterns
    return {'rulePriority':priority, 'selection':selection, 'action':{'type':'expire'}}


def policy(api, name, *rules):
    return api.put_lifecycle_policy(repositoryName=name, lifecyclePolicyText=json.dumps({'rules':rules}))


def image(api, database, name, number, tags, days):
    text = manifest(api, name, json.dumps({'image':number}).encode())
    digest = sha(text.encode())
    for tag in tags or [None]:
        api.put_image(repositoryName=name, imageManifest=text, **({'imageTag':tag} if tag else {}))
    with sqlite3.connect(database) as db:
        db.execute('UPDATE ecr_images SET pushed=? WHERE digest=?', [time.time()-days*86400, digest])
    return digest, text


def wait(api, name, expected):
    deadline = time.monotonic()+10
    while time.monotonic()<deadline:
        found = {i['imageDigest'] for i in api.describe_images(repositoryName=name)['imageDetails']}
        if found == set(expected): return
        time.sleep(.05)
    raise AssertionError((found, expected))


def evaluated(api, name, after=0):
    deadline = time.monotonic()+10
    while time.monotonic()<deadline:
        timestamp = api.get_lifecycle_policy(repositoryName=name)['lastEvaluatedAt'].timestamp()
        if timestamp>after: return timestamp
        time.sleep(.05)
    raise AssertionError('Lifecycle worker did not evaluate policy')


def start(emulator):
    return emulator(executable=os.environ.get('AWS_MOCK_ECR_BINARY'))


def test_higher_priority_selection_protects_retained_images(emulator):
    _, endpoint, database = start(emulator)
    api = client(endpoint); name = 'priority'
    api.create_repository(repositoryName=name)
    old, _ = image(api, database, name, 1, ['prod-old'], 10)
    protected, _ = image(api, database, name, 2, ['prod-current'], 9)
    recent, _ = image(api, database, name, 3, ['dev-new'], 1)
    policy(api, name, rule(priority=2), rule(priority=1, status='tagged', prefixes=['prod']))
    wait(api, name, [protected, recent])
    stamp = evaluated(api, name)
    evaluated(api, name, stamp)
    assert len(api.describe_images(repositoryName=name)['imageDetails']) == 2
    emulator.stop(); start(emulator)
    evaluated(api, name, stamp)
    assert {i['imageDigest'] for i in api.describe_images(repositoryName=name)['imageDetails']} == {protected,recent}
    api.delete_lifecycle_policy(repositoryName=name)
    fails('LifecyclePolicyNotFoundException', api.get_lifecycle_policy, repositoryName=name)
    image(api, database, name, 4, ['prod-added'], 1)
    time.sleep(1.1)
    assert len(api.describe_images(repositoryName=name)['imageDetails']) == 3


def test_tag_patterns_require_every_pattern_and_age_expiry(emulator):
    _, endpoint, database = start(emulator)
    api = client(endpoint); name = 'patterns'
    api.create_repository(repositoryName=name)
    matched, _ = image(api, database, name, 1, ['prod-a','release-a'], 10)
    retained, _ = image(api, database, name, 2, ['release-b'], 10)
    young, _ = image(api, database, name, 3, ['prod-c','release-c'], 1)
    policy(api, name, rule(status='tagged', count=5, days=True, patterns=['prod-*','release-*']))
    wait(api, name, [retained, young])
    result = api.get_lifecycle_policy(repositoryName=name)
    assert result['registryId'] == '000000000000'
    assert result['lastEvaluatedAt'].timestamp() > 0
    for other in [client(endpoint, region='eu-west-1'), client(endpoint,key='111111111111')]:
        other.create_repository(repositoryName=name)
        fails('LifecyclePolicyNotFoundException', other.get_lifecycle_policy, repositoryName=name)


def test_manifest_index_protects_untagged_children_until_deleted(emulator):
    _, endpoint, database = start(emulator)
    api = client(endpoint); name = 'index-protection'
    api.create_repository(repositoryName=name)
    child, text = image(api, database, name, 1, [], 10)
    index = json.dumps({'schemaVersion':2, 'mediaType':INDEX, 'manifests':[{'digest':child,'size':len(text),'mediaType':'application/vnd.oci.image.manifest.v1+json'}]})
    api.put_image(repositoryName=name, imageManifest=index, imageTag='index')
    policy(api, name, rule(status='untagged', count=1, days=True))
    stamp = evaluated(api, name)
    evaluated(api, name, stamp)
    assert {i['imageDigest'] for i in api.describe_images(repositoryName=name)['imageDetails']} == {child,sha(index.encode())}
    api.batch_delete_image(repositoryName=name, imageIds=[{'imageTag':'index'}])
    wait(api, name, [])


def test_rejected_policy_updates_and_atomic_expiration(emulator):
    _, endpoint, database = start(emulator)
    api = client(endpoint); name = 'validation'
    api.create_repository(repositoryName=name)
    original = policy(api, name, rule(count=10))['lifecyclePolicyText']
    invalid_rules = [
        [], [rule(count=0)], [rule(priority=0)], [rule(),rule()],
        [rule(),rule(priority=2,status='untagged')],
        [rule(status='untagged'),rule(priority=2,status='untagged')],
        [rule(status='tagged')], [rule(status='any',prefixes=['prod'])],
        [rule(status='tagged',prefixes=['prod'],patterns=['dev*'])],
        [rule(status='tagged',prefixes=['prod']),rule(priority=2,status='tagged',prefixes=['prod'])],
        [rule(status='tagged',patterns=['*****'])],
    ]
    for rules in invalid_rules:
        fails('InvalidParameterException', api.put_lifecycle_policy, repositoryName=name, lifecyclePolicyText=json.dumps({'rules':rules}).ljust(100))
        assert api.get_lifecycle_policy(repositoryName=name)['lifecyclePolicyText'] == original
    unsupported = rule(); unsupported['action']['type'] = 'transition'
    with pytest.raises(ClientError): policy(api, name, unsupported)
    assert api.get_lifecycle_policy(repositoryName=name)['lifecyclePolicyText'] == original
    first, _ = image(api,database,name,1,['oldest'],10)
    second, _ = image(api,database,name,2,['next'],9)
    with sqlite3.connect(database) as db:
        db.execute(f"CREATE TRIGGER reject_ecr_expiry BEFORE DELETE ON ecr_images WHEN OLD.digest='{second}' BEGIN SELECT RAISE(ABORT,'injected expiry failure'); END")
    policy(api, name, rule(count=1,days=True))
    stamp = api.get_lifecycle_policy(repositoryName=name)['lastEvaluatedAt'].timestamp()
    time.sleep(1.2)
    assert {i['imageDigest'] for i in api.describe_images(repositoryName=name)['imageDetails']} == {first,second}
    assert api.get_lifecycle_policy(repositoryName=name)['lastEvaluatedAt'].timestamp() == stamp
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_ecr_expiry')
    wait(api, name, [])


@pytest.mark.skipif(not os.environ.get('AWS_MOCK_S3_BINARY'), reason='Requires an S3-only executable')
def test_removing_ecr_module_preserves_pending_expiration(emulator):
    import requests
    _, endpoint, database = start(emulator)
    api = client(endpoint); name = 'modular'
    api.create_repository(repositoryName=name)
    digest, _ = image(api, database, name, 1, ['image'], 0)
    policy(api, name, rule(count=1,days=True))
    emulator.stop()
    with sqlite3.connect(database) as db:
        db.execute('UPDATE ecr_images SET pushed=?', [time.time()-10*86400])
    emulator(executable=os.environ['AWS_MOCK_S3_BINARY'])
    assert 'ecr' not in requests.get(endpoint+'/health').json()['services']
    time.sleep(1.2)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT digest FROM ecr_images').fetchall() == [(digest,)]
        assert db.execute('SELECT count(*) FROM ecr_lifecycle').fetchone()[0] == 1
    emulator.stop(); start(emulator)
    wait(api,name,[])
