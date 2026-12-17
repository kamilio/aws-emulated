import os

import pytest
from test_ecr import client, fails


def start(emulator):
    return emulator(executable=os.environ.get('AWS_MOCK_ECR_BINARY'))


def test_template_crud_settings_and_restart(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    template = api.create_repository_creation_template(
        prefix='team', appliedFor=['REPLICATION', 'PULL_THROUGH_CACHE'],
        description='Team repositories', resourceTags=[{'Key': 'team', 'Value': 'one'}],
        imageTagMutability='IMMUTABLE_WITH_EXCLUSION',
        imageTagMutabilityExclusionFilters=[{'filterType': 'WILDCARD', 'filter': 'dev-*'}],
        encryptionConfiguration={'encryptionType': 'AES256'},
    )['repositoryCreationTemplate']
    assert template['prefix'] == 'team'
    assert template['createdAt'] <= template['updatedAt']
    fails('TemplateAlreadyExistsException', api.create_repository_creation_template,
          prefix='team', appliedFor=['REPLICATION'])
    updated = api.update_repository_creation_template(prefix='team', description='Updated')[
        'repositoryCreationTemplate']
    assert updated['createdAt'] == template['createdAt']
    assert updated['resourceTags'] == template['resourceTags']
    assert updated['imageTagMutabilityExclusionFilters'] == template['imageTagMutabilityExclusionFilters']
    emulator.stop()
    start(emulator)
    assert api.describe_repository_creation_templates(prefixes=['team'])[
        'repositoryCreationTemplates'] == [updated]
    cleared = api.update_repository_creation_template(
        prefix='team', resourceTags=[], imageTagMutability='MUTABLE')['repositoryCreationTemplate']
    assert cleared['resourceTags'] == []
    assert 'imageTagMutabilityExclusionFilters' not in cleared
    # Explicit CreateRepository is outside the scenarios that templates apply to.
    assert api.create_repository(repositoryName='team/repo')['repository']['imageTagMutability'] == 'MUTABLE'
    assert api.delete_repository_creation_template(prefix='team')['repositoryCreationTemplate'] == cleared
    assert api.describe_repository_creation_templates(prefixes=['team'])['repositoryCreationTemplates'] == []
    fails('TemplateNotFoundException', api.delete_repository_creation_template, prefix='team')
    fails('TemplateNotFoundException', api.update_repository_creation_template, prefix='team', description='missing')


def test_template_scope_and_pagination(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    for prefix in ['ROOT', 'a', 'team/sub', 'with__underscore', 'with--hyphens/']:
        api.create_repository_creation_template(prefix=prefix, appliedFor=['REPLICATION'])
    first = api.describe_repository_creation_templates(maxResults=2)
    assert first['registryId'] == '000000000000'
    token = first['nextToken']
    second = api.describe_repository_creation_templates(maxResults=2, nextToken=token)
    third = api.describe_repository_creation_templates(maxResults=2, nextToken=second['nextToken'])
    assert [v['prefix'] for p in [first, second, third] for v in p['repositoryCreationTemplates']] == [
        'ROOT', 'a', 'team/sub', 'with--hyphens/', 'with__underscore']
    assert 'nextToken' not in third
    assert api.describe_repository_creation_templates(prefixes=['absent'])['repositoryCreationTemplates'] == []
    fails('InvalidParameterException', api.describe_repository_creation_templates, prefixes=['ROOT'], nextToken=token)
    fails('InvalidParameterException', api.describe_repository_creation_templates, nextToken='invalid')
    for other in [client(endpoint, region='eu-west-1'), client(endpoint, key='111111111111')]:
        assert other.describe_repository_creation_templates()['repositoryCreationTemplates'] == []
        fails('InvalidParameterException', other.describe_repository_creation_templates, nextToken=token)
        other.create_repository_creation_template(prefix='ROOT', appliedFor=['REPLICATION'])
    filtered = api.describe_repository_creation_templates(prefixes=['a', 'ROOT'], maxResults=1)
    assert filtered['repositoryCreationTemplates'][0]['prefix'] == 'ROOT'
    assert api.describe_repository_creation_templates(prefixes=['a', 'ROOT'], nextToken=filtered['nextToken'])[
        'repositoryCreationTemplates'][0]['prefix'] == 'a'


@pytest.mark.parametrize('settings', [
    {'prefix': 'UpperCase'}, {'prefix': 'bad//prefix'}, {'appliedFor': []},
    {'appliedFor': ['UNKNOWN']}, {'appliedFor': ['REPLICATION', 'REPLICATION']},
    {'imageTagMutability': 'INVALID'}, {'imageTagMutability': 'IMMUTABLE_WITH_EXCLUSION'},
    {'encryptionConfiguration': {'encryptionType': 'INVALID'}},
    {'resourceTags': [{'Key': 'same', 'Value': 'a'}, {'Key': 'same', 'Value': 'b'}]},
])
def test_invalid_template_is_not_created(emulator, settings):
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    args = {'prefix': 'test', 'appliedFor': ['REPLICATION'], **settings}
    fails('InvalidParameterException', api.create_repository_creation_template, **args)
    assert api.describe_repository_creation_templates()['repositoryCreationTemplates'] == []


@pytest.mark.parametrize('settings', [
    {'repositoryPolicy': '{"Statement":[]}'}, {'lifecyclePolicy': '{"rules":[]}'},
    {'customRoleArn': 'arn:aws:iam::000000000000:role/template'},
    {'encryptionConfiguration': {'encryptionType': 'KMS'}},
])
def test_template_unsupported_fields_are_atomic(emulator, settings):
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    fails('NotImplemented', api.create_repository_creation_template,
          prefix='test', appliedFor=['REPLICATION'], **settings)
    original = api.create_repository_creation_template(prefix='test', appliedFor=['REPLICATION'])['repositoryCreationTemplate']
    fails('NotImplemented', api.update_repository_creation_template, prefix='test', description='changed', **settings)
    assert api.describe_repository_creation_templates()['repositoryCreationTemplates'] == [original]


def test_create_on_push_selection_settings_and_restart(emulator):
    import requests
    from test_ecr import auth, manifest, MEDIA

    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    headers = auth(api)
    for prefix, scenarios, mutability in [
        ('ROOT', ['CREATE_ON_PUSH'], 'IMMUTABLE'),
        ('team', ['CREATE_ON_PUSH'], 'MUTABLE'),
        ('team/sub/', ['CREATE_ON_PUSH'], 'IMMUTABLE_WITH_EXCLUSION'),
        ('team/blocked', ['REPLICATION'], 'MUTABLE'),
    ]:
        settings = {'imageTagMutability': mutability}
        if mutability.endswith('_WITH_EXCLUSION'):
            settings['imageTagMutabilityExclusionFilters'] = [{'filterType': 'WILDCARD', 'filter': 'dev-*'}]
        api.create_repository_creation_template(
            prefix=prefix, appliedFor=scenarios, resourceTags=[{'Key': 'template', 'Value': prefix}], **settings)
    for name, prefix, mode in [
        ('outside', 'ROOT', 'IMMUTABLE'), ('team', 'ROOT', 'IMMUTABLE'),
        ('teamish/repo', 'ROOT', 'IMMUTABLE'), ('team/repo', 'team', 'MUTABLE'),
        ('team/sub/repo', 'team/sub/', 'IMMUTABLE_WITH_EXCLUSION'),
    ]:
        path = endpoint + '/v2/000000000000/us-east-1/' + name
        assert requests.head(path + '/manifests/latest', headers=headers).status_code == 404
        fails('RepositoryNotFoundException', api.describe_repositories, repositoryNames=[name])
        assert requests.post(path + '/blobs/uploads/', headers=headers).status_code == 202
        repo = api.describe_repositories(repositoryNames=[name])['repositories'][0]
        assert repo['imageTagMutability'] == mode
        assert repo['encryptionConfiguration'] == {'encryptionType': 'AES256'}
        assert repo['imageScanningConfiguration'] == {'scanOnPush': False}
        assert api.list_tags_for_resource(resourceArn=repo['repositoryArn'])['tags'] == [{'Key': 'template', 'Value': prefix}]
    path = endpoint + '/v2/000000000000/us-east-1/team/blocked/repo'
    assert requests.post(path + '/blobs/uploads/', headers=headers).status_code == 404
    fails('RepositoryNotFoundException', api.describe_repositories, repositoryNames=['team/blocked/repo'])
    name = 'team/sub/repo'
    path = endpoint + '/v2/000000000000/us-east-1/' + name
    first = manifest(api, name)
    second = manifest(api, name, b'{"changed":true}')
    for tag, status in [('release', 403), ('dev-latest', 201)]:
        url = path + '/manifests/' + tag
        assert requests.put(url, headers={**headers, 'Content-Type': MEDIA}, data=first).status_code == 201
        assert requests.put(url, headers={**headers, 'Content-Type': MEDIA}, data=second).status_code == status
    api.update_repository_creation_template(prefix='team/sub/', imageTagMutability='MUTABLE', resourceTags=[])
    emulator.stop()
    start(emulator)
    assert api.describe_repositories(repositoryNames=[name])['repositories'][0]['imageTagMutability'] == 'IMMUTABLE_WITH_EXCLUSION'
    assert requests.post(path + '/blobs/uploads/', headers=headers).status_code == 202
    assert api.describe_repositories(repositoryNames=[name])['repositories'][0]['imageTagMutability'] == 'IMMUTABLE_WITH_EXCLUSION'


def test_create_on_push_failures_are_atomic_and_scoped(emulator):
    import requests
    from test_ecr import auth, sha, INDEX

    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    headers = auth(api)
    path = endpoint + '/v2/000000000000/us-east-1/new/repo'
    assert requests.post(path + '/blobs/uploads/', headers=headers).status_code == 404
    api.create_repository_creation_template(prefix='ROOT', appliedFor=['CREATE_ON_PUSH'])
    for method, suffix in [('get', '/tags/list'), ('head', '/blobs/' + sha(b'')),
                           ('delete', '/manifests/latest'), ('patch', '/blobs/uploads/missing')]:
        assert getattr(requests, method)(path + suffix, headers=headers).status_code == 404
    for data in ['bad json', '{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[{"digest":"' + sha(b'absent') + '","mediaType":"application/vnd.oci.image.manifest.v1+json","size":10}]}']:
        assert requests.put(path + '/manifests/latest', headers={**headers, 'Content-Type': INDEX}, data=data).status_code == 400
        fails('RepositoryNotFoundException', api.describe_repositories, repositoryNames=['new/repo'])
    response = requests.post(path + '/blobs/uploads/', params={'digest': sha(b'')}, headers=headers)
    assert response.json()['errors'][0]['code'] == 'NotImplemented'
    fails('RepositoryNotFoundException', api.describe_repositories, repositoryNames=['new/repo'])
    for other, scope in [(client(endpoint, region='eu-west-1'), '000000000000/eu-west-1'),
                         (client(endpoint, key='111111111111'), '111111111111/us-east-1')]:
        assert requests.post(endpoint + '/v2/' + scope + '/new/repo/blobs/uploads/', headers=auth(other)).status_code == 404
    assert requests.post(path + '/blobs/uploads/', headers=headers).status_code == 202
    assert api.describe_repositories(repositoryNames=['new/repo'])['repositories'][0]['imageTagMutability'] == 'MUTABLE'


def test_create_on_push_concurrent_initiation(emulator):
    from concurrent.futures import ThreadPoolExecutor
    import requests
    from test_ecr import auth

    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    api.create_repository_creation_template(prefix='ROOT', appliedFor=['CREATE_ON_PUSH'], imageTagMutability='IMMUTABLE')
    headers = auth(api)
    url = endpoint + '/v2/000000000000/us-east-1/concurrent/blobs/uploads/'
    with ThreadPoolExecutor(max_workers=4) as pool:
        responses = list(pool.map(lambda _: requests.post(url, headers=headers), range(4)))
    assert [response.status_code for response in responses] == [202] * 4
    assert len({response.headers['Location'] for response in responses}) == 4
    repositories = api.describe_repositories()['repositories']
    assert len(repositories) == 1
    assert repositories[0]['imageTagMutability'] == 'IMMUTABLE'
