import os

import pytest
from test_ecr import client, fails


def start(emulator):
    return emulator(executable=os.environ.get('AWS_MOCK_ECR_BINARY'))


def test_pull_through_rule_crud_and_restart(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    created = api.create_pull_through_cache_rule(
        ecrRepositoryPrefix='public', upstreamRegistryUrl='public.ecr.aws')
    assert created['ecrRepositoryPrefix'] == 'public'
    assert created['upstreamRegistryUrl'] == 'public.ecr.aws'
    assert created['registryId'] == '000000000000'
    assert created['upstreamRepositoryPrefix'] == 'ROOT'
    assert created['createdAt'].tzinfo is not None
    rules = api.describe_pull_through_cache_rules()['pullThroughCacheRules']
    assert len(rules) == 1
    original = rules[0]
    for field in ['ecrRepositoryPrefix', 'upstreamRegistryUrl', 'registryId', 'createdAt']:
        assert original[field] == created[field]
    fails('PullThroughCacheRuleAlreadyExistsException', api.create_pull_through_cache_rule,
          ecrRepositoryPrefix='public', upstreamRegistryUrl='quay.io')
    assert api.describe_pull_through_cache_rules()['pullThroughCacheRules'] == [original]
    emulator.stop()
    start(emulator)
    assert api.describe_pull_through_cache_rules(ecrRepositoryPrefixes=['public'])[
        'pullThroughCacheRules'] == [original]
    deleted = api.delete_pull_through_cache_rule(ecrRepositoryPrefix='public')
    for field in ['ecrRepositoryPrefix', 'upstreamRegistryUrl', 'registryId', 'createdAt']:
        assert deleted[field] == original[field]
    assert api.describe_pull_through_cache_rules()['pullThroughCacheRules'] == []
    fails('PullThroughCacheRuleNotFoundException', api.delete_pull_through_cache_rule,
          ecrRepositoryPrefix='public')
    emulator.stop()
    start(emulator)
    assert api.describe_pull_through_cache_rules()['pullThroughCacheRules'] == []
    recreated = api.create_pull_through_cache_rule(
        ecrRepositoryPrefix='public', upstreamRegistryUrl='registry.k8s.io')
    assert recreated['upstreamRegistryUrl'] == 'registry.k8s.io'


def test_pull_through_rule_filters_pagination_and_region(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    for prefix, upstream in [
        ('team/sub/', 'registry.k8s.io'), ('public', 'public.ecr.aws'),
        ('quay', 'quay.io'), ('with_underscore', 'quay.io'),
        ('with-hyphen', 'public.ecr.aws'),
    ]:
        api.create_pull_through_cache_rule(ecrRepositoryPrefix=prefix, upstreamRegistryUrl=upstream)
    first = api.describe_pull_through_cache_rules(maxResults=2)
    token = first['nextToken']
    second = api.describe_pull_through_cache_rules(maxResults=2, nextToken=token)
    third = api.describe_pull_through_cache_rules(maxResults=2, nextToken=second['nextToken'])
    assert [rule['ecrRepositoryPrefix'] for page in [first, second, third]
            for rule in page['pullThroughCacheRules']] == [
        'public', 'quay', 'team/sub', 'with-hyphen', 'with_underscore']
    assert 'nextToken' not in third
    fails('PullThroughCacheRuleNotFoundException', api.describe_pull_through_cache_rules,
          ecrRepositoryPrefixes=['missing'])
    filtered = api.describe_pull_through_cache_rules(
        ecrRepositoryPrefixes=['team/sub', 'public', 'missing'], maxResults=1)
    assert [rule['ecrRepositoryPrefix'] for rule in filtered['pullThroughCacheRules']] == ['public']
    last = api.describe_pull_through_cache_rules(
        ecrRepositoryPrefixes=['team/sub', 'public', 'missing'], nextToken=filtered['nextToken'])
    assert [rule['ecrRepositoryPrefix'] for rule in last['pullThroughCacheRules']] == ['team/sub']
    assert 'nextToken' not in last
    fails('InvalidParameterException', api.describe_pull_through_cache_rules, nextToken='invalid')
    fails('InvalidParameterException', api.describe_pull_through_cache_rules,
          ecrRepositoryPrefixes=['public'], nextToken=token)
    other = client(endpoint, region='eu-west-1')
    assert other.describe_pull_through_cache_rules()['pullThroughCacheRules'] == []
    fails('PullThroughCacheRuleNotFoundException', other.delete_pull_through_cache_rule,
          ecrRepositoryPrefix='public')
    fails('InvalidParameterException', other.describe_pull_through_cache_rules, nextToken=token)
    other.create_pull_through_cache_rule(ecrRepositoryPrefix='public', upstreamRegistryUrl='quay.io')
    assert other.describe_pull_through_cache_rules()['pullThroughCacheRules'][0][
        'upstreamRegistryUrl'] == 'quay.io'
    assert api.describe_pull_through_cache_rules(ecrRepositoryPrefixes=['public'])[
        'pullThroughCacheRules'][0]['upstreamRegistryUrl'] == 'public.ecr.aws'
    other.delete_pull_through_cache_rule(ecrRepositoryPrefix='public')
    assert len(api.describe_pull_through_cache_rules()['pullThroughCacheRules']) == 5


@pytest.mark.parametrize('prefix', ['UpperCase', 'bad//prefix', '/leading', 'bad space', 'a/', 'a' * 31])
def test_invalid_pull_through_prefix_is_not_created(emulator, prefix):
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    fails('InvalidParameterException', api.create_pull_through_cache_rule,
          ecrRepositoryPrefix=prefix, upstreamRegistryUrl='public.ecr.aws')
    assert api.describe_pull_through_cache_rules()['pullThroughCacheRules'] == []


@pytest.mark.parametrize('settings', [
    {'upstreamRegistryUrl': 'public.ecr.aws', 'upstreamRegistry': 'quay'},
    {'upstreamRegistryUrl': 'unsupported.example'},
])
def test_invalid_pull_through_upstream_is_not_created(emulator, settings):
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    code = 'InvalidParameterException' if 'upstreamRegistry' in settings else 'UnsupportedUpstreamRegistryException'
    fails(code, api.create_pull_through_cache_rule, ecrRepositoryPrefix='public', **settings)
    assert api.describe_pull_through_cache_rules()['pullThroughCacheRules'] == []


def test_rule_quota_and_reuse(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    def create(prefix):
        api.create_pull_through_cache_rule(ecrRepositoryPrefix=prefix, upstreamRegistryUrl='quay.io')
    for i in range(50):
        create(f'prefix-{i}')
    fails('LimitExceededException', create, prefix='extra')
    api.delete_pull_through_cache_rule(ecrRepositoryPrefix='prefix-9')
    create('extra')
    assert len(api.describe_pull_through_cache_rules()['pullThroughCacheRules']) == 50


def test_local_ecr_rule_update_keeps_original_mapping(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    role = 'arn:aws:iam::000000000000:role/local'
    upstream = '000000000000.dkr.ecr.eu-west-1.amazonaws.com'
    original = api.create_pull_through_cache_rule(
        ecrRepositoryPrefix='ROOT', upstreamRegistryUrl=upstream, upstreamRegistry='ecr',
        upstreamRepositoryPrefix='team/images', customRoleArn=role)
    updated = api.update_pull_through_cache_rule(ecrRepositoryPrefix='ROOT', customRoleArn=role+'2')
    assert updated['customRoleArn'] == role+'2'
    assert updated['updatedAt'] >= original['createdAt']
    assert updated['upstreamRepositoryPrefix'] == 'team/images'
    fails('InvalidParameterException', api.update_pull_through_cache_rule,
          ecrRepositoryPrefix='ROOT', customRoleArn='invalid')
    emulator.stop()
    start(emulator)
    rule, = api.describe_pull_through_cache_rules()['pullThroughCacheRules']
    assert rule['createdAt'] == original['createdAt']
    assert rule['updatedAt'] == updated['updatedAt']
    assert rule['upstreamRegistryUrl'] == upstream
    assert rule['upstreamRegistry'] == 'ecr'
    assert rule['customRoleArn'] == role+'2'
    assert rule['upstreamRepositoryPrefix'] == 'team/images'
    assert api.delete_pull_through_cache_rule(ecrRepositoryPrefix='ROOT')['customRoleArn'] == role+'2'


def test_rule_metadata_does_not_claim_upstream_connectivity(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    api.create_pull_through_cache_rule(ecrRepositoryPrefix='public', upstreamRegistryUrl='public.ecr.aws')
    fails('NotImplemented', api.validate_pull_through_cache_rule, ecrRepositoryPrefix='public')
    assert api.describe_repositories()['repositories'] == []
