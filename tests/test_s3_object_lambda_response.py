"""WriteGetObjectResponse requires an outstanding Object Lambda GetObject context."""
import boto3
import pytest
import requests
from botocore.config import Config
from botocore.exceptions import ClientError


def test_write_get_object_response_rejects_unmatched_output_without_writing(emulator):
    _, endpoint, _ = emulator()
    api = boto3.client('s3', endpoint_url=endpoint, region_name='us-east-1',
                       aws_access_key_id='test', aws_secret_access_key='test',
                       config=Config(retries={'max_attempts': 0}, inject_host_prefix=False))
    api.create_bucket(Bucket='output-response-test')
    api.put_object(Bucket='output-response-test', Key='keep', Body=b'original')
    with pytest.raises(ClientError) as caught:
        api.write_get_object_response(RequestRoute='output-route', RequestToken='unmatched-token',
                                      StatusCode=200, Body=b'transformed output', ContentType='text/plain')
    assert caught.value.response['Error']['Code'] == 'ValidationError'
    assert caught.value.response['ResponseMetadata']['HTTPStatusCode'] == 400
    # Object Lambda invocation is unsupported, so there are no outstanding output tokens.
    # AWS's WriteGetObjectResponse API Example 3 documents this exact rejection.
    assert caught.value.response['Error']['Message'] == 'Invalid token'
    assert api.get_object(Bucket='output-response-test', Key='keep')['Body'].read() == b'original'
    assert [o['Key'] for o in api.list_objects_v2(Bucket='output-response-test')['Contents']] == ['keep']
    assert [b['Name'] for b in api.list_buckets()['Buckets']] == ['output-response-test']


@pytest.mark.parametrize('headers,missing', [({}, 'x-amz-request-route'),
                         ({'x-amz-request-route': 'output-route'}, 'x-amz-request-token')])
def test_write_get_object_response_requires_output_headers(emulator, headers, missing):
    _, endpoint, _ = emulator()
    response = requests.post(endpoint + '/WriteGetObjectResponse', headers=headers, data=b'output', timeout=5)
    assert response.status_code == 400
    assert '<Code>InvalidRequest</Code>' in response.text
    assert missing + ' is required' in response.text
