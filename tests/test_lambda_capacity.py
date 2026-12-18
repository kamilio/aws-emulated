import pytest
from botocore.exceptions import ClientError

from test_lambda_native import native
from test_lambda_runtime import deployment


def provider(api, name, **kwargs):
    return api.create_capacity_provider(
        CapacityProviderName=name,
        VpcConfig={'SubnetIds': ['subnet-0123456789abcdef0'],
                   'SecurityGroupIds': ['sg-0123456789abcdef0']},
        PermissionsConfig={'CapacityProviderOperatorRoleArn':
                           'arn:aws:iam::000000000000:role/capacity'},
        **kwargs)['CapacityProvider']


def binding(arn):
    return {'LambdaManagedInstancesCapacityProviderConfig': {
        'CapacityProviderArn': arn,
        'PerExecutionEnvironmentMaxConcurrency': 10,
        'ExecutionEnvironmentMemoryGiBPerVCpu': 2.0}}


def create_function(api, name, **kwargs):
    return api.create_function(
        FunctionName=name, Runtime='python3.12', Handler='app.handler',
        Role='arn:aws:iam::000000000000:role/test', MemorySize=2048,
        Code={'ZipFile': deployment('def handler(event, context):\n return event\n')},
        **kwargs)


def test_capacity_provider_crud_tags_pagination_and_restart(native, emulator, name):
    process, api, _ = native
    first = provider(api, name, Tags={'owner': 'original'},
                     InstanceRequirements={'Architectures': ['x86_64'],
                                           'AllowedInstanceTypes': ['m7i.large']},
                     CapacityProviderScalingConfig={'MaxVCpuCount': 20, 'ScalingMode': 'Manual'})
    arn = first['CapacityProviderArn']
    assert first['State'] == 'Active'
    assert first['LastModified']
    assert api.get_capacity_provider(CapacityProviderName=arn)['CapacityProvider'] == first
    with pytest.raises(ClientError, match='ResourceConflictException'):
        provider(api, name)
    second = provider(api, name + '-second')
    page = api.list_capacity_providers(State='Active', MaxItems=1)
    assert len(page['CapacityProviders']) == 1
    next_page = api.list_capacity_providers(State='Active', MaxItems=1, Marker=page['NextMarker'])
    assert {item['CapacityProviderArn'] for item in page['CapacityProviders'] + next_page['CapacityProviders']} == {
        arn, second['CapacityProviderArn']}
    assert not next_page.get('NextMarker')
    assert api.list_capacity_providers(State='Failed')['CapacityProviders'] == []
    assert api.list_tags(Resource=arn)['Tags'] == {'owner': 'original'}
    api.tag_resource(Resource=arn, Tags={'owner': 'changed', 'remove': 'yes', 'also': 'remove'})
    api.untag_resource(Resource=arn, TagKeys=['remove', 'also'])
    updated = api.update_capacity_provider(
        CapacityProviderName=name,
        CapacityProviderScalingConfig={'MaxVCpuCount': 40, 'ScalingMode': 'Auto',
            'ScalingPolicies': [{'PredefinedMetricType': 'LambdaCapacityProviderAverageCPUUtilization',
                                 'TargetValue': 60.0}]},
        PropagateTags={'Mode': 'Explicit', 'ExplicitTags': {'team': 'compute'}},
        TelemetryConfig={'LoggingConfig': {'SystemLogLevel': 'INFO', 'LogGroup': '/capacity/test'}})['CapacityProvider']
    assert updated['CapacityProviderScalingConfig']['MaxVCpuCount'] == 40
    assert updated['InstanceRequirements'] == first['InstanceRequirements']
    process.terminate()
    process.wait(timeout=20)
    emulator('--docker', '/nonexistent/docker')
    assert api.get_capacity_provider(CapacityProviderName=name)['CapacityProvider'] == updated
    assert api.list_tags(Resource=arn)['Tags'] == {'owner': 'changed'}
    assert api.delete_capacity_provider(CapacityProviderName=arn)['CapacityProvider']['State'] == 'Deleting'
    for action in [api.get_capacity_provider, api.delete_capacity_provider]:
        with pytest.raises(ClientError, match='ResourceNotFoundException'):
            action(CapacityProviderName=name)
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        api.list_tags(Resource=arn)


def test_capacity_provider_validation_and_atomic_update(native, name):
    _, api, _ = native
    item = provider(api, name)
    for patch in [
        {'CapacityProviderScalingConfig': {'MaxVCpuCount': 15001}},
        {'CapacityProviderScalingConfig': {'ScalingMode': 'invalid'}},
        {'PropagateTags': {'Mode': 'invalid'}},
    ]:
        with pytest.raises(ClientError, match='InvalidParameterValueException'):
            api.update_capacity_provider(CapacityProviderName=name, **patch)
        assert api.get_capacity_provider(CapacityProviderName=name)['CapacityProvider'] == item
    with pytest.raises(ClientError, match='InvalidParameterValueException'):
        api.list_capacity_providers(MaxItems=51)
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        api.list_function_versions_by_capacity_provider(CapacityProviderName=name + '-missing')


def test_capacity_binding_versions_pagination_and_deletion(native, name):
    _, api, _ = native
    arn = provider(api, name)['CapacityProviderArn']
    config = binding(arn)
    function = create_function(api, name, CapacityProviderConfig=config, Publish=True)
    assert function['CapacityProviderConfig'] == config
    api.update_function_configuration(FunctionName=name, Description='second version')
    second = api.publish_version(FunctionName=name)['Version']
    page = api.list_function_versions_by_capacity_provider(CapacityProviderName=name, MaxItems=1)
    assert page['CapacityProviderArn'] == arn
    following = api.list_function_versions_by_capacity_provider(
        CapacityProviderName=arn, MaxItems=1, Marker=page['NextMarker'])
    versions = page['FunctionVersions'] + following['FunctionVersions']
    assert {v['FunctionArn'].rsplit(':', 1)[-1] for v in versions} == {'1', second}
    assert all(v['State'] == 'Active' for v in versions)
    with pytest.raises(ClientError, match='ResourceConflictException'):
        api.delete_capacity_provider(CapacityProviderName=name)
    api.delete_function(FunctionName=name, Qualifier='1')
    assert len(api.list_function_versions_by_capacity_provider(CapacityProviderName=name)['FunctionVersions']) == 1
    api.delete_function(FunctionName=name)
    assert api.list_function_versions_by_capacity_provider(CapacityProviderName=name)['FunctionVersions'] == []
    api.delete_capacity_provider(CapacityProviderName=name)


def test_function_scaling_versions_validation_and_restart(native, emulator, name):
    process, api, _ = native
    arn = provider(api, name)['CapacityProviderArn']
    created = create_function(api, name, CapacityProviderConfig=binding(arn), Publish=True)
    api.create_alias(FunctionName=name, Name='live', FunctionVersion='1')
    expected = {'MinExecutionEnvironments': 2, 'MaxExecutionEnvironments': 8}
    assert api.put_function_scaling_config(
        FunctionName=name, Qualifier='1', FunctionScalingConfig=expected)['FunctionState'] == 'Active'
    saved = api.get_function_scaling_config(FunctionName=name, Qualifier='1')
    assert saved['FunctionArn'] == created['FunctionArn'].removesuffix(':1') + ':1'
    assert saved['RequestedFunctionScalingConfig'] == expected
    assert saved['AppliedFunctionScalingConfig'] == expected
    for qualifier in ['$LATEST', 'live']:
        with pytest.raises(ClientError, match='InvalidParameterValueException'):
            api.put_function_scaling_config(FunctionName=name, Qualifier=qualifier, FunctionScalingConfig=expected)
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        api.get_function_scaling_config(FunctionName=name, Qualifier='99')
    for invalid in [{'MinExecutionEnvironments': 9, 'MaxExecutionEnvironments': 8},
                    {'MaxExecutionEnvironments': 15001}]:
        with pytest.raises(ClientError, match='InvalidParameterValueException'):
            api.put_function_scaling_config(FunctionName=name, Qualifier='1', FunctionScalingConfig=invalid)
        assert api.get_function_scaling_config(FunctionName=name, Qualifier='1')['RequestedFunctionScalingConfig'] == expected
    zero = {'MinExecutionEnvironments': 0, 'MaxExecutionEnvironments': 0}
    assert api.put_function_scaling_config(FunctionName=name, Qualifier='1', FunctionScalingConfig=zero)['FunctionState'] == 'Deactivated'
    assert api.get_function_configuration(FunctionName=name, Qualifier='1')['State'] == 'Deactivated'
    assert api.put_function_scaling_config(FunctionName=name, Qualifier='1', FunctionScalingConfig=expected)['FunctionState'] == 'Active'
    published = api.publish_version(FunctionName=name, PublishTo='LATEST_PUBLISHED')
    assert published['Version'] == '$LATEST.PUBLISHED'
    latest = {'MinExecutionEnvironments': 1, 'MaxExecutionEnvironments': 3}
    api.put_function_scaling_config(FunctionName=name, Qualifier='$LATEST.PUBLISHED', FunctionScalingConfig=latest)
    process.terminate()
    process.wait(timeout=20)
    emulator('--docker', '/nonexistent/docker')
    assert api.get_function_scaling_config(FunctionName=name, Qualifier='1')['AppliedFunctionScalingConfig'] == expected
    assert api.get_function_scaling_config(FunctionName=name, Qualifier='$LATEST.PUBLISHED')['AppliedFunctionScalingConfig'] == latest
    api.update_function_configuration(FunctionName=name, Description='republished')
    api.publish_version(FunctionName=name, PublishTo='LATEST_PUBLISHED')
    assert api.get_function_configuration(FunctionName=name, Qualifier='$LATEST.PUBLISHED')['Description'] == 'republished'
    assert api.get_function_scaling_config(FunctionName=name, Qualifier='$LATEST.PUBLISHED')['AppliedFunctionScalingConfig'] == latest
    assert api.get_function_scaling_config(FunctionName=name, Qualifier='1')['AppliedFunctionScalingConfig'] == expected


def test_function_capacity_binding_update_and_missing_provider(native, name):
    _, api, _ = native
    create_function(api, name)
    missing = 'arn:aws:lambda:us-east-1:000000000000:capacity-provider:missing'
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        api.update_function_configuration(FunctionName=name, CapacityProviderConfig=binding(missing))
    assert not api.get_function_configuration(FunctionName=name).get('CapacityProviderConfig')
    arn = provider(api, name)['CapacityProviderArn']
    updated = api.update_function_configuration(FunctionName=name, CapacityProviderConfig=binding(arn))
    assert updated['CapacityProviderConfig'] == binding(arn)
    api.publish_version(FunctionName=name)
    assert api.get_function_configuration(FunctionName=name, Qualifier='1')['CapacityProviderConfig'] == binding(arn)


def test_scaling_defaults_reset_and_recreation(native, name):
    _, api, _ = native
    arn = provider(api, name)['CapacityProviderArn']
    config = binding(arn)
    created = create_function(api, name, CapacityProviderConfig=config, Publish=True)
    default = {'MinExecutionEnvironments': 3}
    def applied(version):
        return api.get_function_scaling_config(FunctionName=name, Qualifier=version)['AppliedFunctionScalingConfig']
    assert applied('1') == default
    api.put_function_scaling_config(FunctionName=name, Qualifier='1',
        FunctionScalingConfig={'MinExecutionEnvironments': 1, 'MaxExecutionEnvironments': 5})
    api.put_function_scaling_config(FunctionName=name, Qualifier='1',
        FunctionScalingConfig={'MaxExecutionEnvironments': 9})
    assert applied('1') == {**default, 'MaxExecutionEnvironments': 9}
    revision = api.get_function_configuration(FunctionName=name)['RevisionId']
    changed = api.update_function_code(FunctionName=name, Publish=True, RevisionId=revision,
        ZipFile=deployment('def handler(event, context):\n return 2\n'))
    assert changed['Version'] == '2' and applied('2') == default
    assert created['Version'] == '1'
    api.delete_function(FunctionName=name)
    create_function(api, name, CapacityProviderConfig=config, Publish=True)
    assert applied('1') == default


def test_capacity_provider_scope_and_invalid_binding(native, name):
    from test_sns import client
    _, api, _ = native
    arn = provider(api, name)['CapacityProviderArn']
    for other in [client(api.meta.endpoint_url, 'lambda', account='111122223333'),
                  client(api.meta.endpoint_url, 'lambda', region='eu-west-1')]:
        assert other.list_capacity_providers()['CapacityProviders'] == []
        for reference in [arn, name]:
            with pytest.raises(ClientError, match='ResourceNotFoundException'):
                other.get_capacity_provider(CapacityProviderName=reference)
    config = binding(arn)
    config['LambdaManagedInstancesCapacityProviderConfig']['PerExecutionEnvironmentMaxConcurrency'] = 1601
    with pytest.raises(ClientError, match='InvalidParameterValueException'):
        create_function(api, name, CapacityProviderConfig=config)
    assert api.list_functions()['Functions'] == []
