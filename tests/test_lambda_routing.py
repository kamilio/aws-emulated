"""Lambda API additions stay within Lambda routing without affecting S3."""
import re

import boto3
import pytest
import requests
from botocore.config import Config
from botocore.exceptions import ClientError


OPERATIONS = [
    ('CheckpointDurableExecution', {'DurableExecutionArn': 'fixture', 'ClientToken': '550d3a61-5c60-4613-8b56-29b361540c1c'}),
    ('CreateCapacityProvider', {}),
    ('DeleteCapacityProvider', {'CapacityProviderName': 'fixture'}),
    ('DeleteDurableExecution', {'DurableExecutionArn': 'fixture'}),
    ('GetCapacityProvider', {'CapacityProviderName': 'fixture'}),
    ('GetDurableExecution', {'DurableExecutionArn': 'fixture'}),
    ('GetDurableExecutionHistory', {'DurableExecutionArn': 'fixture'}),
    ('GetDurableExecutionState', {'DurableExecutionArn': 'fixture'}),
    ('GetFunctionScalingConfig', {'FunctionName': 'fixture'}),
    ('ListCapacityProviders', {}),
    ('ListDurableExecutionsByFunction', {'FunctionName': 'fixture'}),
    ('ListFunctionVersionsByCapacityProvider', {'CapacityProviderName': 'fixture'}),
    ('PauseDurableExecution', {'DurableExecutionArn': 'fixture', 'ClientToken': '9b8472ef-4f36-4217-82d8-91239d434d8a'}),
    ('PutFunctionScalingConfig', {'FunctionName': 'fixture'}),
    ('ResumeDurableExecution', {'DurableExecutionArn': 'fixture', 'ClientToken': '9572aef2-8bff-4514-8fa9-c431c741d92b'}),
    ('SendDurableExecutionCallbackFailure', {'CallbackId': 'fixture'}),
    ('SendDurableExecutionCallbackHeartbeat', {'CallbackId': 'fixture'}),
    ('SendDurableExecutionCallbackSuccess', {'CallbackId': 'fixture'}),
    ('StopDurableExecution', {'DurableExecutionArn': 'fixture'}),
    ('UpdateCapacityProvider', {'CapacityProviderName': 'fixture'}),
]


def test_new_lambda_operations_do_not_fall_through_to_s3(emulator):
    _, endpoint, _ = emulator()
    options = dict(endpoint_url=endpoint, region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")
    api = boto3.client("lambda", **options, config=Config(parameter_validation=False,retries={"max_attempts":0}))
    s3 = boto3.client("s3", **options)
    s3v4 = boto3.client("s3", **options, config=Config(signature_version="s3v4"))
    objects = set()
    for operation, _ in OPERATIONS:
        path = api.meta.service_model.operation_model(operation).http["requestUri"].split("?",1)[0]
        bucket, key = re.sub(r"\{[^}]+\}","fixture",path.lstrip("/")).split("/",1)
        if bucket not in {b for b, _ in objects}: s3.create_bucket(Bucket=bucket)
        s3.put_object(Bucket=bucket,Key=key,Body=b"preserved")
        objects.add((bucket,key))
    for operation, params in OPERATIONS:
        with pytest.raises(ClientError) as failure:
            api._make_api_call(operation,params)
        assert failure.value.response["Error"]["Code"] == "NotImplemented", operation
    for bucket, key in objects:
        assert s3.get_object(Bucket=bucket,Key=key)["Body"].read() == b"preserved"
        url=s3.generate_presigned_url("get_object",Params=dict(Bucket=bucket,Key=key))
        assert requests.get(url,timeout=5).content == b"preserved"
        url=s3v4.generate_presigned_url("get_object",Params=dict(Bucket=bucket,Key=key))
        assert requests.get(url,timeout=5).content == b"preserved"
    for bucket in {b for b, _ in objects}:
        assert {o["Key"] for o in s3.list_objects_v2(Bucket=bucket)["Contents"]} == {k for b,k in objects if b==bucket}
    assert api.list_functions()["Functions"] == []
    from test_lambda import create
    create(api,"routing-function",Publish=True)
    assert api.get_function(FunctionName="routing-function",Qualifier="1")["Configuration"]["Version"] == "1"
    api.delete_function(FunctionName="routing-function",Qualifier="1")
    api.delete_function(FunctionName="routing-function")
