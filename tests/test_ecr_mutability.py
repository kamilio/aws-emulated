import os

import boto3
import pytest
from botocore.config import Config

from test_ecr import client, fails, manifest, sha


@pytest.mark.parametrize('mode,blocked', [
    ('MUTABLE', set()),
    ('IMMUTABLE', {'dev-main', 'release', 'v1.0', 'v1x0', 'DEV-main'}),
    ('IMMUTABLE_WITH_EXCLUSION', {'release', 'v1x0', 'DEV-main'}),
    ('MUTABLE_WITH_EXCLUSION', {'dev-main', 'v1.0'}),
])
def test_mutability_updates_control_existing_tags(emulator, mode, blocked):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_ECR_BINARY'))
    ecr = client(endpoint)
    name = 'tag-mutability'
    repository = ecr.create_repository(repositoryName=name)['repository']
    original = manifest(ecr, name)
    changed = manifest(ecr, name, b'{"version":2}')
    tags = ['dev-main', 'release', 'v1.0', 'v1x0', 'DEV-main']
    for tag in tags:
        ecr.put_image(repositoryName=name, imageManifest=original, imageTag=tag)
    settings = {'imageTagMutability': mode}
    if mode.endswith('_WITH_EXCLUSION'):
        settings['imageTagMutabilityExclusionFilters'] = [
            {'filterType': 'WILDCARD', 'filter': 'dev-*'},
            {'filterType': 'WILDCARD', 'filter': 'v1.0'},
        ]
    result = ecr.put_image_tag_mutability(repositoryName=name, **settings)
    assert {k: v for k, v in result.items() if k != 'ResponseMetadata'} == {
        'registryId': repository['registryId'], 'repositoryName': name, **settings,
    }
    emulator.stop()
    emulator(executable=os.environ.get('AWS_MOCK_ECR_BINARY'))
    described = ecr.describe_repositories(repositoryNames=[name])['repositories'][0]
    assert all(described[k] == v for k, v in settings.items())
    for tag in tags:
        fails('ImageAlreadyExistsException', ecr.put_image,
              repositoryName=name, imageManifest=original, imageTag=tag)
        if tag in blocked:
            fails('ImageTagAlreadyExistsException', ecr.put_image,
                  repositoryName=name, imageManifest=changed, imageTag=tag)
        else:
            ecr.put_image(repositoryName=name, imageManifest=changed, imageTag=tag)
        image = ecr.batch_get_image(repositoryName=name, imageIds=[{'imageTag': tag}])['images'][0]
        assert image['imageId']['imageDigest'] == sha((original if tag in blocked else changed).encode())
    # A new tag can refer to an existing digest even when tags are immutable.
    ecr.put_image(repositoryName=name, imageManifest=original, imageTag='new-tag')
    result = ecr.put_image_tag_mutability(repositoryName=name, imageTagMutability='MUTABLE')
    assert 'imageTagMutabilityExclusionFilters' not in result
    described = ecr.describe_repositories(repositoryNames=[name])['repositories'][0]
    assert 'imageTagMutabilityExclusionFilters' not in described
    ecr.put_image(repositoryName=name, imageManifest=changed, imageTag='new-tag')


@pytest.mark.parametrize('settings', [
    {},
    {'imageTagMutability': 'OTHER'},
    {'imageTagMutability': 'IMMUTABLE_WITH_EXCLUSION'},
    {'imageTagMutability': 'MUTABLE', 'imageTagMutabilityExclusionFilters': []},
    {'imageTagMutability': 'MUTABLE', 'imageTagMutabilityExclusionFilters': [{'filterType': 'WILDCARD', 'filter': '*'}]},
    *[{'imageTagMutability': 'MUTABLE_WITH_EXCLUSION', 'imageTagMutabilityExclusionFilters': filters}
      for filters in [
          [],
          [{'filterType': 'WILDCARD', 'filter': '*'}] * 6,
          [{'filterType': 'PREFIX', 'filter': 'dev'}],
          [{'filterType': 'WILDCARD', 'filter': 'a*b*c*d*e*'}],
          [{'filterType': 'WILDCARD', 'filter': ''}],
          [{'filterType': 'WILDCARD', 'filter': 'x' * 129}],
          [{'filterType': 'WILDCARD', 'filter': 'dev/?'}],
          [{'filterType': 'WILDCARD', 'filter': 'rélease'}],
      ]],
])
def test_invalid_mutability_updates_preserve_repository(emulator, settings):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_ECR_BINARY'))
    ecr = boto3.client('ecr', endpoint_url=endpoint, region_name='us-east-1',
                       aws_access_key_id='test', aws_secret_access_key='test',
                       config=Config(parameter_validation=False, retries={'max_attempts': 0}))
    ecr.create_repository(repositoryName='validation', imageTagMutability='IMMUTABLE')
    fails('InvalidParameterException', ecr.put_image_tag_mutability,
          repositoryName='validation', **settings)
    assert ecr.describe_repositories(repositoryNames=['validation'])['repositories'][0]['imageTagMutability'] == 'IMMUTABLE'


def test_untagged_duplicate_manifest(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_ECR_BINARY'))
    ecr = client(endpoint)
    ecr.create_repository(repositoryName='untagged')
    text = manifest(ecr, 'untagged')
    ecr.put_image(repositoryName='untagged', imageManifest=text)
    fails('ImageAlreadyExistsException', ecr.put_image,
          repositoryName='untagged', imageManifest=text)
    ecr.put_image(repositoryName='untagged', imageManifest=text, imageTag='first-tag')
