import json
import os
import sqlite3

from test_ecr import INDEX, MEDIA, client, fails, manifest, sha, upload


def start(emulator):
    return emulator(executable=os.environ.get('AWS_MOCK_ECR_BINARY'))[1]


def rule(region):
    return {'destinations': [{'region': region, 'registryId': '000000000000'}],
            'repositoryFilters': [{'filter': 'team/', 'filterType': 'PREFIX_MATCH'}]}


def status(api, tag):
    return api.describe_image_replication_status(
        repositoryName='team/app', imageId={'imageTag': tag})['replicationStatuses']


def test_replication_filters_templates_restart_and_no_chaining(emulator):
    endpoint = start(emulator)
    source = client(endpoint)
    west = client(endpoint, 'us-west-2')
    europe = client(endpoint, 'eu-west-1')
    assert source.describe_registry()['replicationConfiguration'] == {'rules': []}
    name = 'team/app'
    source.create_repository(repositoryName=name)
    source.put_image(repositoryName=name, imageTag='old', imageManifest=manifest(source, name))
    config = {'rules': [rule('us-west-2')]}
    assert source.put_replication_configuration(replicationConfiguration=config)['replicationConfiguration'] == config
    fails('InvalidParameterException', source.put_replication_configuration,
          replicationConfiguration={'rules': [rule('us-east-1')]})
    west.put_replication_configuration(replicationConfiguration={'rules': [rule('eu-west-1')]})
    west.create_repository_creation_template(prefix='team', appliedFor=['REPLICATION'],
                                             imageTagMutability='IMMUTABLE')
    emulator.stop()
    start(emulator)
    assert source.describe_registry()['replicationConfiguration'] == config
    assert status(source, 'old') == []
    assert west.describe_repositories()['repositories'] == []
    source.create_repository(repositoryName='other')
    source.put_image(repositoryName='other', imageTag='latest', imageManifest=manifest(source, 'other'))
    data = b'local layer'
    doc = json.loads(manifest(source, name, b'{"os":"linux"}'))
    doc['layers'].append({'digest': upload(source, name, data), 'size': len(data),
                          'mediaType': 'application/vnd.oci.image.layer.v1.tar'})
    body = json.dumps(doc)
    source.put_image(repositoryName=name, imageTag='new', imageManifest=body)
    assert status(source, 'new') == [dict(rule('us-west-2')['destinations'][0], status='COMPLETE')]
    repos = west.describe_repositories()['repositories']
    assert len(repos) == 1 and repos[0]['imageTagMutability'] == 'IMMUTABLE'
    assert west.batch_get_image(repositoryName=name, imageIds=[{'imageTag': 'new'}])['images'][0]['imageManifest'] == body
    assert west.batch_check_layer_availability(repositoryName=name, layerDigests=[sha(data)])['layers'][0]['layerSize'] == len(data)
    assert europe.describe_repositories()['repositories'] == []
    source.put_replication_configuration(replicationConfiguration={'rules': []})
    source.put_image(repositoryName=name, imageTag='later', imageManifest=manifest(source, name, b'{"v":2}'))
    assert west.list_images(repositoryName=name)['imageIds'] == [{'imageDigest': sha(body.encode()), 'imageTag': 'new'}]
    emulator.stop()
    start(emulator)
    assert status(source, 'new')[0]['status'] == 'COMPLETE'
    assert status(source, 'later') == []


def test_index_replication_copies_preexisting_children_without_tags(emulator):
    endpoint = start(emulator)
    source = client(endpoint)
    target = client(endpoint, 'us-west-2')
    name = 'team/app'
    source.create_repository(repositoryName=name)
    child = manifest(source, name)
    source.put_image(repositoryName=name, imageTag='child', imageManifest=child)
    source.put_replication_configuration(replicationConfiguration={'rules': [rule('us-west-2')]})
    index = json.dumps({'schemaVersion': 2, 'mediaType': INDEX,
                        'manifests': [{'digest': sha(child.encode()), 'size': len(child), 'mediaType': MEDIA}]})
    source.put_image(repositoryName=name, imageTag='multi', imageManifest=index)
    result = target.batch_get_image(repositoryName=name, imageIds=[{'imageTag': 'multi'}, {'imageDigest': sha(child.encode())}])
    assert {i['imageManifest'] for i in result['images']} == {index, child}
    assert status(source, 'child') == []
    assert status(source, 'multi')[0]['status'] == 'COMPLETE'


def test_immutable_destination_and_opt_in_deletion(emulator):
    endpoint = start(emulator)
    source = client(endpoint)
    west = client(endpoint, 'us-west-2')
    east = client(endpoint, 'us-east-2')
    name = 'team/app'
    source.create_repository(repositoryName=name)
    west.create_repository(repositoryName=name, imageTagMutability='IMMUTABLE')
    original = manifest(west, name)
    west.put_image(repositoryName=name, imageTag='live', imageManifest=original)
    source.put_replication_configuration(replicationConfiguration={'rules': [
        dict(rule('us-west-2'), deleteReplication={'enabled': True}), rule('us-east-2')]})
    body = manifest(source, name, b'{"v":3}')
    digest = sha(body.encode())
    source.put_image(repositoryName=name, imageTag='live', imageManifest=body)
    assert all(item['status'] == 'COMPLETE' for item in status(source, 'live'))
    assert {'imageDigest': digest} in west.list_images(repositoryName=name)['imageIds']
    for tag in ('extra', 'another'):
        source.put_image(repositoryName=name, imageTag=tag, imageManifest=body)
    source.batch_delete_image(repositoryName=name, imageIds=[{'imageTag': 'extra'}])
    assert west.describe_images(repositoryName=name, imageIds=[{'imageDigest': digest}])['imageDetails'][0]['imageTags'] == ['another']
    source.batch_delete_image(repositoryName=name, imageIds=[{'imageDigest': digest}])
    assert west.list_images(repositoryName=name)['imageIds'] == [{'imageTag': 'live', 'imageDigest': sha(original.encode())}]
    assert len(east.list_images(repositoryName=name)['imageIds']) == 3


def test_replication_destination_rollback_retry_and_expiration(emulator):
    from test_ecr_lifecycle import image, policy, rule as expiration, wait

    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_ECR_BINARY'))
    source = client(endpoint)
    west = client(endpoint, 'us-west-2')
    east = client(endpoint, 'us-east-2')
    name = 'team/app'
    source.create_repository(repositoryName=name)
    source.put_replication_configuration(replicationConfiguration={'rules': [
        dict(rule('us-west-2'), deleteReplication={'enabled': True}), rule('us-east-2')]})
    with sqlite3.connect(database) as db:
        db.execute("""CREATE TRIGGER fail_west BEFORE INSERT ON ecr_images
                      WHEN (SELECT region FROM ecr_repositories WHERE id=NEW.repository)='us-west-2'
                      BEGIN SELECT RAISE(ABORT, 'local copy failed'); END""")
    digest, body = image(source, database, name, 1, ['release'], 10)
    assert {item['region']: item['status'] for item in status(source, 'release')} == {
        'us-west-2': 'FAILED', 'us-east-2': 'COMPLETE'}
    assert west.describe_repositories()['repositories'] == []
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER fail_west')
    source.put_image(repositoryName=name, imageTag='retry', imageManifest=body)
    assert {item['status'] for item in status(source, 'retry')} == {'COMPLETE'}
    wait(west, name, [digest])
    policy(source, name, expiration(days=True))
    wait(source, name, [])
    wait(west, name, [])
    wait(east, name, [digest])
