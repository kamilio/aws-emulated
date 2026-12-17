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
