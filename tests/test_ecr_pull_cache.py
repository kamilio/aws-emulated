import json
import os

from test_ecr import INDEX, MEDIA, client, fails, manifest, sha, upload


def start(emulator):
    return emulator(executable=os.environ.get('AWS_MOCK_ECR_BINARY'))[1]


def rule(api, prefix='cache', upstream='ROOT'):
    api.create_pull_through_cache_rule(
        ecrRepositoryPrefix=prefix,
        upstreamRegistryUrl='000000000000.dkr.ecr.eu-west-1.amazonaws.com',
        upstreamRegistry='ecr', upstreamRepositoryPrefix=upstream,
        customRoleArn='arn:aws:iam::000000000000:role/local')


def test_cold_tag_pull_copies_layers_and_survives_rule_deletion_and_restart(emulator):
    endpoint = start(emulator)
    source = client(endpoint, 'eu-west-1')
    target = client(endpoint)
    source.create_repository(repositoryName='team/app')
    config = b'{"os":"linux"}'
    layer = b'local cached image layer'
    doc = json.loads(manifest(source, 'team/app', config))
    doc['layers'].append({'digest': upload(source, 'team/app', layer),
                          'size': len(layer), 'mediaType': 'application/vnd.oci.image.layer.v1.tar'})
    body = json.dumps(doc)
    source.put_image(repositoryName='team/app', imageTag='latest', imageManifest=body)
    rule(target, upstream='team')
    assert target.describe_repositories()['repositories'] == []
    result = target.batch_get_image(repositoryName='cache/app', imageIds=[{'imageTag': 'latest'}])
    assert result['failures'] == []
    image, = result['images']
    assert image['repositoryName'] == 'cache/app'
    assert image['registryId'] == '000000000000'
    assert image['imageManifest'] == body
    assert image['imageId'] == {'imageTag': 'latest', 'imageDigest': sha(body.encode())}
    assert image['imageManifestMediaType'] == MEDIA
    target.delete_pull_through_cache_rule(ecrRepositoryPrefix='cache')
    source.delete_repository(repositoryName='team/app', force=True)
    emulator.stop()
    start(emulator)
    assert target.describe_pull_through_cache_rules()['pullThroughCacheRules'] == []
    cached = target.batch_get_image(repositoryName='cache/app', imageIds=[
        {'imageTag': 'latest'}, {'imageDigest': sha(body.encode())}])
    assert cached['failures'] == []
    assert [item['imageManifest'] for item in cached['images']] == [body, body]
    available = target.batch_check_layer_availability(
        repositoryName='cache/app', layerDigests=[sha(config), sha(layer)])
    assert available['failures'] == []
    assert {item['layerDigest']: (item['layerAvailability'], item['layerSize'])
            for item in available['layers']} == {
        sha(config): ('AVAILABLE', len(config)), sha(layer): ('AVAILABLE', len(layer))}


def test_digest_pull_and_index_children_are_cached_without_source_tags(emulator):
    endpoint = start(emulator)
    source = client(endpoint, 'eu-west-1')
    target = client(endpoint)
    source.create_repository(repositoryName='app')
    child = manifest(source, 'app')
    source.put_image(repositoryName='app', imageTag='child', imageManifest=child)
    index = json.dumps({'schemaVersion': 2, 'mediaType': INDEX, 'manifests': [
        {'digest': sha(child.encode()), 'size': len(child), 'mediaType': MEDIA}]})
    source.put_image(repositoryName='app', imageTag='multi', imageManifest=index)
    rule(target)
    result = target.batch_get_image(repositoryName='cache/app', imageIds=[{'imageDigest': sha(index.encode())}])
    assert result['failures'] == []
    assert result['images'][0]['imageManifest'] == index
    assert result['images'][0]['imageId'] == {'imageDigest': sha(index.encode())}
    target.delete_pull_through_cache_rule(ecrRepositoryPrefix='cache')
    source.delete_repository(repositoryName='app', force=True)
    result = target.batch_get_image(repositoryName='cache/app', imageIds=[{'imageDigest': sha(child.encode())}])
    assert result['failures'] == []
    assert result['images'][0]['imageManifest'] == child
    assert {item['imageDigest'] for item in target.list_images(repositoryName='cache/app')['imageIds']} == {
        sha(index.encode()), sha(child.encode())}
    assert all('imageTag' not in item for item in target.list_images(repositoryName='cache/app')['imageIds'])
    assert target.batch_check_layer_availability(repositoryName='cache/app', layerDigests=[sha(b'{}')])[
        'layers'][0]['layerAvailability'] == 'AVAILABLE'


def test_pull_through_creation_template_selection_and_existing_repository(emulator):
    endpoint = start(emulator)
    source = client(endpoint, 'eu-west-1')
    target = client(endpoint)
    rule(target)
    for prefix, scenarios, mode in [
        ('ROOT', ['PULL_THROUGH_CACHE'], 'IMMUTABLE'),
        ('cache', ['PULL_THROUGH_CACHE'], 'MUTABLE'),
        ('cache/team', ['PULL_THROUGH_CACHE'], 'IMMUTABLE_WITH_EXCLUSION'),
        ('cache/replication', ['REPLICATION'], 'IMMUTABLE'),
    ]:
        settings = {'imageTagMutability': mode}
        if mode.endswith('_WITH_EXCLUSION'):
            settings['imageTagMutabilityExclusionFilters'] = [{'filterType': 'WILDCARD', 'filter': 'dev-*'}]
        target.create_repository_creation_template(
            prefix=prefix, appliedFor=scenarios, resourceTags=[{'Key': 'template', 'Value': prefix}], **settings)
    target.create_repository(repositoryName='cache/existing', imageTagMutability='IMMUTABLE')
    for name, prefix, mode in [
        ('app', 'cache', 'MUTABLE'),
        ('team/app', 'cache/team', 'IMMUTABLE_WITH_EXCLUSION'),
        ('teamish/app', 'cache', 'MUTABLE'),
        ('replication/app', None, 'MUTABLE'),
        ('existing', None, 'IMMUTABLE'),
    ]:
        source.create_repository(repositoryName=name)
        body = manifest(source, name)
        source.put_image(repositoryName=name, imageTag='latest', imageManifest=body)
        result = target.batch_get_image(repositoryName='cache/' + name, imageIds=[{'imageTag': 'latest'}])
        assert result['failures'] == []
        assert result['images'][0]['imageManifest'] == body
        repo, = target.describe_repositories(repositoryNames=['cache/' + name])['repositories']
        assert repo['imageTagMutability'] == mode
        assert target.list_tags_for_resource(resourceArn=repo['repositoryArn'])['tags'] == (
            [{'Key': 'template', 'Value': prefix}] if prefix else [])
        if mode.endswith('_WITH_EXCLUSION'):
            assert repo['imageTagMutabilityExclusionFilters'] == [{'filterType': 'WILDCARD', 'filter': 'dev-*'}]
    rule(target, 'ROOT')
    source.create_repository(repositoryName='outside')
    body = manifest(source, 'outside')
    source.put_image(repositoryName='outside', imageTag='latest', imageManifest=body)
    assert target.batch_get_image(repositoryName='outside', imageIds=[{'imageTag': 'latest'}])[
        'images'][0]['imageManifest'] == body
    repo, = target.describe_repositories(repositoryNames=['outside'])['repositories']
    assert repo['imageTagMutability'] == 'IMMUTABLE'
    assert target.list_tags_for_resource(resourceArn=repo['repositoryArn'])['tags'] == [
        {'Key': 'template', 'Value': 'ROOT'}]


def test_rule_longest_prefix_root_mapping_and_component_boundaries(emulator):
    endpoint = start(emulator)
    source = client(endpoint, 'eu-west-1')
    target = client(endpoint)
    rule(target, 'ROOT', 'root')
    rule(target, 'cache', 'base')
    rule(target, 'cache/team', 'specific')
    for destination, upstream in [
        ('app', 'root/app'), ('cache', 'root/cache'),
        ('cacheish/app', 'root/cacheish/app'), ('cache/app', 'base/app'),
        ('cache/team/app', 'specific/app'), ('cache/teamish/app', 'base/teamish/app'),
    ]:
        source.create_repository(repositoryName=upstream)
        body = manifest(source, upstream, json.dumps({'source': upstream}).encode())
        source.put_image(repositoryName=upstream, imageTag='latest', imageManifest=body)
        result = target.batch_get_image(repositoryName=destination, imageIds=[{'imageTag': 'latest'}])
        assert result['failures'] == []
        assert result['images'][0]['imageManifest'] == body


def test_missing_images_do_not_create_repositories_or_hide_cached_results(emulator):
    endpoint = start(emulator)
    source = client(endpoint, 'eu-west-1')
    target = client(endpoint)
    rule(target)
    source.create_repository(repositoryName='app')
    body = manifest(source, 'app')
    source.put_image(repositoryName='app', imageTag='latest', imageManifest=body)
    for name, identifier in [
        ('cache/absent', {'imageTag': 'latest'}),
        ('cache/app', {'imageTag': 'absent'}),
        ('cache/app', {'imageDigest': sha(b'absent')}),
    ]:
        result = target.batch_get_image(repositoryName=name, imageIds=[identifier])
        assert result['images'] == []
        failure, = result['failures']
        assert failure['imageId'] == identifier
        assert failure['failureCode'] == 'ImageNotFound'
        assert target.describe_repositories()['repositories'] == []
    result = target.batch_get_image(repositoryName='cache/app', imageIds=[
        {'imageTag': 'absent'}, {'imageTag': 'latest'}])
    assert result['images'][0]['imageManifest'] == body
    assert result['failures'][0]['failureCode'] == 'ImageNotFound'
    fails('RepositoryNotFoundException', target.batch_get_image,
          repositoryName='unmatched/app', imageIds=[{'imageTag': 'latest'}])
    for other in [client(endpoint, 'us-west-2'), client(endpoint, key='111111111111')]:
        fails('RepositoryNotFoundException', other.batch_get_image,
              repositoryName='cache/app', imageIds=[{'imageTag': 'latest'}])


def test_registry_manifest_and_blob_reads_share_the_sdk_cache(emulator):
    import requests
    from test_ecr import auth

    endpoint = start(emulator)
    source, target = client(endpoint, 'eu-west-1'), client(endpoint)
    source.create_repository(repositoryName='team/app')
    config = b'{"arch":"amd64"}'
    body = manifest(source, 'team/app', config)
    source.put_image(repositoryName='team/app', imageTag='stable', imageManifest=body)
    rule(target, upstream='team')
    base = endpoint + '/v2/000000000000/us-east-1/cache/app'
    headers = auth(target)
    path = base + '/manifests/stable'
    response = requests.head(path, headers=headers, timeout=5)
    assert response.status_code == 200
    assert response.headers['Docker-Content-Digest'] == sha(body.encode())
    source.delete_repository(repositoryName='team/app', force=True)
    assert requests.get(path, headers=headers, timeout=5).text == body
    assert requests.get(base + '/blobs/' + sha(config), headers=headers, timeout=5).content == config
    cached = target.batch_get_image(repositoryName='cache/app', imageIds=[{'imageTag': 'stable'}])
    assert cached['images'][0]['imageManifest'] == body
