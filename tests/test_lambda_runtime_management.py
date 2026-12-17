import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError
from test_lambda import create, deployment


def client(endpoint, region='us-east-1', account='test'):
    return boto3.client('lambda', endpoint_url=endpoint, region_name=region, aws_access_key_id=account, aws_secret_access_key='test', config=Config(retries={'max_attempts': 0}))


def get(api, name='runtime-mode', **kwargs):
    return api.get_runtime_management_config(FunctionName=name, **kwargs)


def put(api, mode, name='runtime-mode', **kwargs):
    return api.put_runtime_management_config(FunctionName=name, UpdateRuntimeOn=mode, **kwargs)


def test_runtime_modes_versions_publishing_restart_and_recreation(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    created = create(api, 'runtime-mode', Publish=True)
    assert get(api)['UpdateRuntimeOn'] == 'Auto'
    assert get(api, Qualifier='1')['UpdateRuntimeOn'] == 'Auto'
    changed = put(api, 'FunctionUpdate')
    assert changed['UpdateRuntimeOn'] == 'FunctionUpdate'
    assert changed.get('RuntimeVersionArn') is None
    assert changed['FunctionArn'] == created['FunctionArn'].rsplit(':', 1)[0]
    api.update_function_configuration(FunctionName='runtime-mode', Description='changed')
    second = api.publish_version(FunctionName='runtime-mode')['Version']
    assert get(api, Qualifier=second)['UpdateRuntimeOn'] == 'FunctionUpdate'
    put(api, 'Auto', Qualifier=second)
    assert get(api)['UpdateRuntimeOn'] == 'FunctionUpdate'
    assert get(api, Qualifier=second)['UpdateRuntimeOn'] == 'Auto'
    third = api.update_function_code(FunctionName='runtime-mode', ZipFile=deployment('def handler(event, context):\n return 3\n'), Publish=True)['Version']
    assert get(api, Qualifier=third)['UpdateRuntimeOn'] == 'FunctionUpdate'
    process.kill(); process.wait(timeout=10); emulator()
    assert get(api)['UpdateRuntimeOn'] == 'FunctionUpdate'
    assert get(api, Qualifier=third)['UpdateRuntimeOn'] == 'FunctionUpdate'
    api.delete_function(FunctionName='runtime-mode', Qualifier=third)
    with pytest.raises(ClientError):
        get(api, Qualifier=third)
    api.delete_function(FunctionName='runtime-mode')
    create(api, 'runtime-mode')
    assert get(api)['UpdateRuntimeOn'] == 'Auto'


def test_runtime_management_validation_isolation_and_manual_limit(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    create(api, 'runtime-mode', Publish=True)
    for mode, options in [('Unknown', {}), ('Manual', {}), ('Manual', {'RuntimeVersionArn': 'invalid-format-long-enough-for-model'}), ('Auto', {'RuntimeVersionArn': 'arn:aws:lambda:us-east-1::runtime:abc'}), ('Manual', {'RuntimeVersionArn': 'arn:aws:lambda:us-west-2::runtime:abc'})]:
        with pytest.raises(ClientError) as error:
            put(api, mode, **options)
        assert error.value.response['Error']['Code'] == 'InvalidParameterValueException'
    with pytest.raises(ClientError) as error:
        put(api, 'Manual', RuntimeVersionArn='arn:aws:lambda:us-east-1::runtime:abcdef123456')
    assert error.value.response['Error']['Code'] == 'NotImplemented'
    assert get(api)['UpdateRuntimeOn'] == 'Auto'
    api.create_alias(FunctionName='runtime-mode', Name='live', FunctionVersion='1')
    with pytest.raises(ClientError):
        put(api, 'FunctionUpdate', Qualifier='live')
    with pytest.raises(ClientError):
        get(api, Qualifier='999')
    for other in [client(endpoint, region='us-west-2'), client(endpoint, account='111111111111')]:
        with pytest.raises(ClientError):
            get(other)
    west = client(endpoint, region='us-west-2')
    create(west, 'runtime-mode')
    put(api, 'FunctionUpdate')
    assert get(west)['UpdateRuntimeOn'] == 'Auto'
