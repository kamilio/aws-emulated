import concurrent.futures

import pytest
from botocore.exceptions import ClientError

from test_lambda_capacity import binding, create_function, provider
from test_lambda_concurrency import until
from test_lambda_native import native
from test_lambda_runtime import deployment, invoke


SOURCE = '''import os, time
def handler(event, context):
 if event.get('entered'):
  open(event['entered'], 'w').close()
  while not os.path.exists(event['release']): time.sleep(.01)
 return {'version': context.function_version, 'value': os.environ.get('VALUE', 'original')}
'''


def test_managed_native_publication_routes_and_freezes_code_and_configuration(native, name):
    _, api, _ = native
    arn = provider(api, name)['CapacityProviderArn']
    create_function(api, name, CapacityProviderConfig=binding(arn))
    api.update_function_code(FunctionName=name, ZipFile=deployment(SOURCE))
    with pytest.raises(ClientError, match='ResourceConflictException'):
        invoke(api, name)
    published = api.publish_version(FunctionName=name, PublishTo='LATEST_PUBLISHED')
    assert published['Version'] == '$LATEST.PUBLISHED'
    for options in [{}, {'Qualifier': '$LATEST.PUBLISHED'}]:
        response, value = invoke(api, name, **options)
        assert 'FunctionError' not in response, value
        assert response['ExecutedVersion'] == '$LATEST.PUBLISHED'
        assert value == {'version': '$LATEST.PUBLISHED', 'value': 'original'}

    numbered = api.publish_version(FunctionName=name)['Version']
    api.update_function_configuration(FunctionName=name, Environment={'Variables': {'VALUE': 'changed'}})
    api.update_function_code(FunctionName=name, ZipFile=deployment(SOURCE.replace("'original'", "'new-code'")))
    assert invoke(api, name)[1]['value'] == 'original'
    assert invoke(api, name, Qualifier=numbered)[1] == {'version': numbered, 'value': 'original'}
    api.publish_version(FunctionName=name, PublishTo='LATEST_PUBLISHED')
    assert invoke(api, name)[1] == {'version': '$LATEST.PUBLISHED', 'value': 'changed'}
    assert invoke(api, name, Qualifier=numbered)[1]['value'] == 'original'
    api.update_function_configuration(FunctionName=name, Environment={'Variables': {}})
    assert invoke(api, name)[1]['value'] == 'changed'
    api.update_function_code(FunctionName=name, ZipFile=deployment(SOURCE.replace("'original'", "'republished-code'")),
                             Publish=True, PublishTo='LATEST_PUBLISHED')
    assert invoke(api, name)[1]['value'] == 'republished-code'
    assert invoke(api, name, Qualifier=numbered)[1]['value'] == 'original'
    api.delete_function(FunctionName=name)
    api.delete_capacity_provider(CapacityProviderName=name)


def test_managed_native_deactivation_is_per_version(native, name):
    _, api, _ = native
    arn = provider(api, name)['CapacityProviderArn']
    create_function(api, name, CapacityProviderConfig=binding(arn), Publish=True, PublishTo='LATEST_PUBLISHED')
    numbered = api.publish_version(FunctionName=name)['Version']
    for qualifier, other in [('$LATEST.PUBLISHED', numbered), (numbered, '$LATEST.PUBLISHED')]:
        api.put_function_scaling_config(FunctionName=name, Qualifier=qualifier,
            FunctionScalingConfig={'MinExecutionEnvironments': 0, 'MaxExecutionEnvironments': 0})
        with pytest.raises(ClientError, match='ResourceConflictException'):
            invoke(api, name, Qualifier=qualifier)
        if qualifier == '$LATEST.PUBLISHED':
            with pytest.raises(ClientError, match='ResourceConflictException'):
                invoke(api, name)
        assert 'FunctionError' not in invoke(api, name, Qualifier=other)[0]
        api.put_function_scaling_config(FunctionName=name, Qualifier=qualifier,
            FunctionScalingConfig={'MinExecutionEnvironments': 0, 'MaxExecutionEnvironments': 1})
        assert 'FunctionError' not in invoke(api, name, Qualifier=qualifier)[0]
    api.delete_function(FunctionName=name)
    api.delete_capacity_provider(CapacityProviderName=name)


def test_managed_native_max_concurrency_is_per_version(native, name):
    _, api, database = native
    arn = provider(api, name)['CapacityProviderArn']
    config = binding(arn)
    config['LambdaManagedInstancesCapacityProviderConfig']['PerExecutionEnvironmentMaxConcurrency'] = 1
    create_function(api, name, CapacityProviderConfig=config, Timeout=30)
    api.update_function_code(FunctionName=name, ZipFile=deployment(SOURCE), Publish=True, PublishTo='LATEST_PUBLISHED')
    numbered = api.publish_version(FunctionName=name)['Version']
    for qualifier in ['$LATEST.PUBLISHED', numbered]:
        api.put_function_scaling_config(FunctionName=name, Qualifier=qualifier,
            FunctionScalingConfig={'MinExecutionEnvironments': 0, 'MaxExecutionEnvironments': 1})
    entered = database.parent / (name + '-entered')
    release = database.parent / (name + '-release')
    try:
        for qualifier, other in [('$LATEST.PUBLISHED', numbered), (numbered, '$LATEST.PUBLISHED')]:
            with concurrent.futures.ThreadPoolExecutor() as pool:
                held = pool.submit(invoke, api, name,
                    {'entered': str(entered), 'release': str(release)}, Qualifier=qualifier)
                try:
                    until(entered.exists)
                    with pytest.raises(ClientError, match='TooManyRequestsException') as error:
                        invoke(api, name, Qualifier=qualifier)
                    assert error.value.response['ResponseMetadata']['HTTPStatusCode'] == 429
                    if qualifier == '$LATEST.PUBLISHED':
                        with pytest.raises(ClientError, match='TooManyRequestsException'):
                            invoke(api, name)
                    response, value = invoke(api, name, Qualifier=other)
                    assert 'FunctionError' not in response, value
                    assert value['version'] == other
                finally:
                    release.touch()
                response, value = held.result(timeout=10)
                assert 'FunctionError' not in response, value
                assert value['version'] == qualifier
            assert 'FunctionError' not in invoke(api, name, Qualifier=qualifier)[0]
            entered.unlink()
            release.unlink()
    finally:
        entered.unlink(missing_ok=True)
        release.unlink(missing_ok=True)
        api.delete_function(FunctionName=name)
        api.delete_capacity_provider(CapacityProviderName=name)


def test_managed_async_routes_to_published_code(native, name):
    import json
    _, api, database = native
    arn = provider(api, name)['CapacityProviderArn']
    create_function(api, name, CapacityProviderConfig=binding(arn))
    source = """import pathlib
def handler(event, context):
 pathlib.Path(event['marker']).write_text(context.function_version)
"""
    api.update_function_code(FunctionName=name, ZipFile=deployment(source),
                             Publish=True, PublishTo='LATEST_PUBLISHED')
    api.update_function_code(FunctionName=name, ZipFile=deployment(source.replace(
        'context.function_version', '"unpublished"')))
    marker = database.parent / (name + '-async-version')
    response = api.invoke(FunctionName=name, InvocationType='Event',
                          Payload=json.dumps({'marker': str(marker)}).encode())
    assert response['StatusCode'] == 202
    until(lambda: marker.exists() and marker.stat().st_size > 0)
    assert marker.read_text() == '$LATEST.PUBLISHED'
