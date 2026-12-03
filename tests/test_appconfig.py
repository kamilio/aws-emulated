import concurrent.futures
import datetime
import json
import os
import sqlite3

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError


def client(endpoint, account='test', region='us-east-1'):
    return boto3.client('appconfig', endpoint_url=endpoint, aws_access_key_id=account,
                        aws_secret_access_key='test', region_name=region,
                        config=Config(retries={'max_attempts': 0}))


@pytest.fixture
def appconfig(emulator):
    process, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_APPCONFIG_BINARY'))
    return process, client(endpoint), database


def error(code, call, **args):
    with pytest.raises(ClientError) as caught:
        call(**args)
    assert caught.value.response['Error']['Code'] == code, caught.value


def resources(api, bake=0, kind='AWS.Freeform'):
    app = api.create_application(Name='application', Tags={'owner': 'local'})['Id']
    env = api.create_environment(ApplicationId=app, Name='development')['Id']
    profile = api.create_configuration_profile(ApplicationId=app, Name='settings', LocationUri='hosted', Type=kind)['Id']
    strategy = api.create_deployment_strategy(Name='instant', DeploymentDurationInMinutes=0,
                                              FinalBakeTimeInMinutes=bake, GrowthFactor=100)['Id']
    return app, env, profile, strategy


def upload(api, app, profile, content=b'\x00\xffbinary\n', **args):
    return api.create_hosted_configuration_version(ApplicationId=app, ConfigurationProfileId=profile,
                                                   Content=content, ContentType='application/octet-stream', **args)


def deploy(api, app, env, profile, strategy, version):
    return api.start_deployment(ApplicationId=app, EnvironmentId=env, ConfigurationProfileId=profile,
                                DeploymentStrategyId=strategy, ConfigurationVersion=str(version))


def retrieve(api, app, env, profile, **args):
    return api.get_configuration(Application=app, Environment=env, Configuration=profile, ClientId='local', **args)


def test_binary_versions_updates_tags_restart_and_scope(appconfig, emulator):
    process, api, database = appconfig
    app, env, profile, strategy = resources(api)
    version = upload(api, app, profile, VersionLabel='release-one', Description='binary config')
    assert version['Content'].read() == b'\x00\xffbinary\n'
    assert version['VersionNumber'] == 1 and version['VersionLabel'] == 'release-one'
    deploy(api, app, env, profile, strategy, 'release-one')
    assert retrieve(api, 'application', 'development', 'settings')['Content'].read() == b'\x00\xffbinary\n'
    cached = retrieve(api, app, env, profile, ClientConfigurationVersion='1')
    assert cached['ResponseMetadata']['HTTPStatusCode'] == 204
    assert 'content-type' not in cached['ResponseMetadata']['HTTPHeaders']
    assert 'content-length' not in cached['ResponseMetadata']['HTTPHeaders']
    api.update_application(ApplicationId=app, Name='renamed', Description='updated')
    api.update_environment(ApplicationId=app, EnvironmentId=env, Name='local', Monitors=[])
    api.update_configuration_profile(ApplicationId=app, ConfigurationProfileId=profile, Name='config', Description='versioned')
    api.update_deployment_strategy(DeploymentStrategyId=strategy, GrowthFactor=25, Description='changed')
    for resource in [f'application/{app}', f'application/{app}/environment/{env}',
                     f'application/{app}/configurationprofile/{profile}', f'deploymentstrategy/{strategy}',
                     f'application/{app}/environment/{env}/deployment/1']:
        arn = f'arn:aws:appconfig:us-east-1:000000000000:{resource}'
        api.tag_resource(ResourceArn=arn, Tags={'a': 'one', 'b': 'two', 'comma,key': 'literal'})
        api.untag_resource(ResourceArn=arn, TagKeys=['a', 'b', 'comma,key'])
        assert not {'a', 'b', 'comma,key'} & api.list_tags_for_resource(ResourceArn=arn)['Tags'].keys()
    for other in [client(api.meta.endpoint_url, region='us-west-2'), client(api.meta.endpoint_url, account='111122223333')]:
        assert other.list_applications()['Items'] == []
        error('ResourceNotFoundException', other.get_application, ApplicationId=app)
    process.kill(); process.wait(timeout=10)
    emulator(executable=os.environ.get('AWS_MOCK_APPCONFIG_BINARY'))
    assert api.get_application(ApplicationId=app)['Name'] == 'renamed'
    assert retrieve(api, 'renamed', 'local', 'config')['Content'].read() == b'\x00\xffbinary\n'
    assert api.get_deployment(ApplicationId=app, EnvironmentId=env, DeploymentNumber=1)['GrowthFactor'] == 100
    api.delete_application(ApplicationId=app)
    with sqlite3.connect(database) as db:
        for table in ['appconfig_versions', 'appconfig_deployments', 'appconfig_active']:
            assert db.execute(f'SELECT count(*) FROM {table}').fetchone()[0] == 0


def test_names_ambiguity_and_scoped_pagination(appconfig):
    _, api, _ = appconfig
    first = api.create_application(Name='duplicate')['Id']
    second = api.create_application(Name='duplicate')['Id']
    api.create_application(Name=first)
    assert api.get_application(ApplicationId=first)['Id'] == first
    error('BadRequestException', api.get_application, ApplicationId='duplicate')
    error('BadRequestException', api.delete_application, ApplicationId='duplicate')
    first_page = api.list_applications(MaxResults=1)
    token = first_page['NextToken']
    error('BadRequestException', client(api.meta.endpoint_url, region='us-west-2').list_applications, NextToken=token)
    error('BadRequestException', api.list_environments, ApplicationId=first, NextToken=token)
    all_ids = [v['Id'] for page in api.get_paginator('list_applications').paginate(PaginationConfig={'PageSize': 1}) for v in page['Items']]
    assert len(set(all_ids)) == 3
    error('BadRequestException', api.list_applications, NextToken='garbage')
    error('BadRequestException', api.list_applications, MaxResults=51)
    # Profile and environment name lookup never leaks across applications.
    env = api.create_environment(ApplicationId=first, Name='shared')['Id']
    error('ResourceNotFoundException', api.get_environment, ApplicationId=second, EnvironmentId=env)


def test_version_numbers_never_reuse_and_concurrent_preconditions(appconfig):
    _, api, database = appconfig
    app, env, profile, strategy = resources(api)
    upload(api, app, profile)
    api.delete_hosted_configuration_version(ApplicationId=app, ConfigurationProfileId=profile, VersionNumber=1)
    assert upload(api, app, profile, LatestVersionNumber=1)['VersionNumber'] == 2
    def write():
        try:
            return upload(api, app, profile, LatestVersionNumber=2)['VersionNumber']
        except ClientError as e:
            return e.response['Error']['Code']
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        results = list(pool.map(lambda _: write(), range(6)))
    assert results.count(3) == 1 and results.count('ConflictException') == 5
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_version BEFORE INSERT ON appconfig_versions BEGIN SELECT RAISE(FAIL,'injected'); END")
    error('InternalError', upload, api=api, app=app, profile=profile)
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER reject_version')
    assert upload(api, app, profile)['VersionNumber'] == 4
    upload(api, app, profile, VersionLabel='labeled')
    error('ConflictException', upload, api=api, app=app, profile=profile, VersionLabel='labeled')
    listed = api.list_hosted_configuration_versions(ApplicationId=app, ConfigurationProfileId=profile, VersionLabel='labeled')['Items']
    assert len(listed) == 1 and listed[0]['VersionNumber'] == 5


def test_bake_revert_history_and_atomic_failure(appconfig):
    _, api, database = appconfig
    app, env, profile, strategy = resources(api)
    upload(api, app, profile, b'first'); upload(api, app, profile, b'second')
    one = deploy(api, app, env, profile, strategy, 1)
    assert one['State'] == 'COMPLETE' and isinstance(one['CompletedAt'], datetime.datetime)
    api.update_deployment_strategy(DeploymentStrategyId=strategy, FinalBakeTimeInMinutes=10)
    two = deploy(api, app, env, profile, strategy, 2)
    assert two['State'] == 'BAKING' and retrieve(api, app, env, profile)['Content'].read() == b'second'
    error('BadRequestException', api.stop_deployment, ApplicationId=app, EnvironmentId=env, DeploymentNumber=1, AllowRevert=True)
    error('BadRequestException', api.stop_deployment, ApplicationId=app, EnvironmentId=env, DeploymentNumber=2)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_revert BEFORE UPDATE ON appconfig_deployments BEGIN SELECT RAISE(FAIL,'injected'); END")
    error('InternalError', api.stop_deployment, ApplicationId=app, EnvironmentId=env, DeploymentNumber=2, AllowRevert=True)
    assert retrieve(api, app, env, profile)['Content'].read() == b'second'
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER reject_revert')
    assert api.stop_deployment(ApplicationId=app, EnvironmentId=env, DeploymentNumber=2, AllowRevert=True)['State'] == 'ROLLED_BACK'
    assert retrieve(api, app, env, profile)['Content'].read() == b'first'
    assert api.stop_deployment(ApplicationId=app, EnvironmentId=env, DeploymentNumber=1, AllowRevert=True)['State'] == 'REVERTED'
    error('BadRequestException', retrieve, api=api, app=app, env=env, profile=profile)
    three = deploy(api, app, env, profile, strategy, 2)
    with sqlite3.connect(database) as db:
        past = (datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(minutes=11)).isoformat()
        db.execute("UPDATE appconfig_deployments SET document=json_set(document,'$.StartedAt',?) WHERE number=3", (past,))
    assert api.get_deployment(ApplicationId=app, EnvironmentId=env, DeploymentNumber=three['DeploymentNumber'])['State'] == 'COMPLETE'
    api.delete_deployment_strategy(DeploymentStrategyId=strategy)
    assert api.get_deployment(ApplicationId=app, EnvironmentId=env, DeploymentNumber=3)['FinalBakeTimeInMinutes'] == 10


@pytest.mark.parametrize("first", ["1", "01"])
def test_missing_previous_version_cannot_change_active_configuration(appconfig, first):
    _, api, _ = appconfig
    app, env, profile, strategy = resources(api)
    upload(api, app, profile, b'first'); upload(api, app, profile, b'second')
    deploy(api, app, env, profile, strategy, first)
    assert retrieve(api, app, env, profile)["ConfigurationVersion"] == first
    deploy(api, app, env, profile, strategy, 2)
    api.delete_hosted_configuration_version(ApplicationId=app, ConfigurationProfileId=profile, VersionNumber=1)
    error('BadRequestException', api.stop_deployment, ApplicationId=app, EnvironmentId=env, DeploymentNumber=2, AllowRevert=True)
    assert retrieve(api, app, env, profile)['Content'].read() == b'second'
    assert api.get_deployment(ApplicationId=app, EnvironmentId=env, DeploymentNumber=2)['State'] == 'COMPLETE'


def test_feature_flags_empty_config_and_builtin_strategies(appconfig):
    _, api, _ = appconfig
    app, env, profile, strategy = resources(api, kind='AWS.AppConfig.FeatureFlags')
    content = {'values': {'off': {'enabled': False, 'secret': 'hidden'}, 'on': {'enabled': True, 'count': 3, '_createdAt': 'internal'}}}
    upload(api, app, profile, json.dumps(content).encode()); deploy(api, app, env, profile, strategy, 1)
    assert json.loads(retrieve(api, app, env, profile)['Content'].read()) == {'off': {'enabled': False}, 'on': {'enabled': True, 'count': 3}}
    upload(api, app, profile, b''); deploy(api, app, env, profile, strategy, 2)
    response = retrieve(api, app, env, profile)
    assert response['ResponseMetadata']['HTTPStatusCode'] == 200 and response['Content'].read() == b''
    assert response['ContentType'] == 'application/octet-stream'
    builtins = [v for v in api.list_deployment_strategies()['Items'] if v['Id'].startswith('AppConfig.')]
    assert len(builtins) == 3
    error('BadRequestException', api.delete_deployment_strategy, DeploymentStrategyId='AppConfig.AllAtOnce')
    error('BadRequestException', retrieve, api=api, app=app, env='missing', profile=profile)
    error('ResourceNotFoundException', retrieve, api=api, app='missing', env=env, profile=profile)


def test_deployment_pagination_survives_restart_and_revert_window(appconfig, emulator):
    process, api, database = appconfig
    app, env, profile, strategy = resources(api)
    upload(api, app, profile)
    for _ in range(4):
        deploy(api, app, env, profile, strategy, 1)
    first = api.list_deployments(ApplicationId=app, EnvironmentId=env, MaxResults=2)
    assert [v['DeploymentNumber'] for v in first['Items']] == [4, 3]
    process.kill(); process.wait(timeout=10)
    emulator(executable=os.environ.get('AWS_MOCK_APPCONFIG_BINARY'))
    second = api.list_deployments(ApplicationId=app, EnvironmentId=env, MaxResults=2, NextToken=first['NextToken'])
    assert [v['DeploymentNumber'] for v in second['Items']] == [2, 1]
    with sqlite3.connect(database) as db:
        old = (datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(hours=73)).isoformat()
        db.execute("UPDATE appconfig_deployments SET document=json_set(document,'$.CompletedAt',?) WHERE number=4", (old,))
    error('BadRequestException', api.stop_deployment, ApplicationId=app, EnvironmentId=env, DeploymentNumber=4, AllowRevert=True)
    assert retrieve(api, app, env, profile)['Content'].read() == b'\x00\xffbinary\n'


def test_appconfig_routes_do_not_shadow_s3_buckets(emulator):
    binary = os.environ.get('AWS_MOCK_APPCONFIG_S3_BINARY')
    if not binary:
        pytest.skip('Set AWS_MOCK_APPCONFIG_S3_BINARY to a cli,appconfig,s3 build')
    _, endpoint, _ = emulator(executable=binary)
    s3 = boto3.client('s3', endpoint_url=endpoint, aws_access_key_id='test', aws_secret_access_key='test', region_name='us-east-1')
    for bucket in ['applications', 'deploymentstrategies', 'configuration', 'configurationsessions']:
        s3.create_bucket(Bucket=bucket)
        s3.put_object(Bucket=bucket, Key='data', Body=b'object')
        assert s3.get_object(Bucket=bucket, Key='data')['Body'].read() == b'object'
    api = client(endpoint)
    app = api.create_application(Name='app')['Id']
    assert api.get_application(ApplicationId=app)['Name'] == 'app'
    assert len(s3.list_buckets()['Buckets']) == 4
