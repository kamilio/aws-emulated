"""Browser form uploads, including the bounded SigV4 POST issued by Poe agents."""
import base64
import json
from datetime import datetime, timedelta, timezone

import boto3
import pytest
import requests
from botocore.config import Config


@pytest.fixture(params=['local', 'discovered'])
def upload(emulator, tmp_path, request):
    if request.param == 'discovered':
        discovery = tmp_path / 'discovery.json'
        discovery.write_text(json.dumps({'services': {}}))
        _, endpoint, _ = emulator('--service-endpoints', str(discovery))
        discovery.write_text(json.dumps({'services': {'s3': endpoint, 'sqs': endpoint}}))
    else:
        _, endpoint, _ = emulator()
    s3 = boto3.client('s3', endpoint_url=endpoint, region_name='us-east-1',
        aws_access_key_id='123456789012', aws_secret_access_key='local',
        config=Config(signature_version='s3v4', retries={'max_attempts': 0}))
    s3.create_bucket(Bucket='post-uploads')
    s3.put_bucket_versioning(Bucket='post-uploads', VersioningConfiguration={'Status': 'Enabled'})
    return s3, endpoint


def form(s3, key='assets/upload', **fields):
    fields = {'Content-Type': 'image/png', **fields}
    return s3.generate_presigned_post('post-uploads', key, Fields=fields,
        Conditions=[{k: v} for k, v in fields.items()] + [['content-length-range', 3, 3]])


def send(post, data=b'png', fields=None, **kwargs):
    return requests.post(post['url'], data=post['fields'] if fields is None else fields,
        files={'file': ('picture.png', data, 'image/png')}, timeout=5, allow_redirects=False, **kwargs)


def test_upload_versions_metadata_response_and_restart(upload, emulator):
    s3, _ = upload
    post = form(s3, key='assets/space +雪', **{'success_action_status': '201', 'x-amz-meta-user': '1001'})
    first = send(post)
    assert first.status_code == 201, first.text
    assert '<Key>assets/space +雪</Key>' in first.text
    second = send(post, b'new')
    assert second.status_code == 201, second.text
    assert second.headers['x-amz-version-id'] != first.headers['x-amz-version-id']
    emulator.stop()
    emulator()
    current = s3.get_object(Bucket='post-uploads', Key='assets/space +雪')
    assert current['Body'].read() == b'new'
    assert current['ContentType'] == 'image/png'
    assert current['Metadata'] == {'user': '1001'}
    assert s3.get_object(Bucket='post-uploads', Key='assets/space +雪', VersionId=first.headers['x-amz-version-id'])['Body'].read() == b'png'


@pytest.mark.parametrize('change', ['expired', 'size', 'key', 'content-type', 'uncovered', 'duplicate', 'missing-file', 'truncated'])
def test_invalid_upload_never_changes_existing_object(upload, change):
    s3, _ = upload
    post = form(s3)
    assert send(post).status_code == 204
    fields = post['fields'].copy()
    data = b'bad'
    if change == 'expired':
        policy = json.loads(base64.b64decode(fields['policy']))
        policy['expiration'] = (datetime.now(timezone.utc) - timedelta(seconds=1)).isoformat()
        fields['policy'] = base64.b64encode(json.dumps(policy).encode()).decode()
    elif change == 'size': data = b'too large'
    elif change == 'key': fields['key'] = 'another/key'
    elif change == 'content-type': fields['Content-Type'] = 'text/plain'
    elif change == 'uncovered': fields['x-amz-meta-unsigned'] = 'extra'
    elif change == 'duplicate': fields = list(fields.items()) + [('key', 'assets/upload')]
    if change == 'missing-file':
        response = requests.post(post['url'], files={k: (None, v) for k, v in fields.items()}, timeout=5)
    elif change == 'truncated':
        prepared = requests.Request('POST', post['url'], data=fields, files={'file': ('p.png', b'bad')}).prepare()
        response = requests.post(post['url'], headers={'Content-Type': prepared.headers['Content-Type']}, data=prepared.body[:-10], timeout=5)
    else: response = send(post, data, fields)
    assert response.status_code in (400, 403), response.text
    assert s3.get_object(Bucket='post-uploads', Key='assets/upload')['Body'].read() == b'png'
    assert len(s3.list_object_versions(Bucket='post-uploads')['Versions']) == 1


def test_redirect_filename_prefix_and_cors(upload):
    s3, _ = upload
    s3.put_bucket_cors(Bucket='post-uploads', CORSConfiguration={'CORSRules': [{
        'AllowedOrigins': ['https://app.example'], 'AllowedMethods': ['POST'], 'ExposeHeaders': ['ETag']}]})
    post = form(s3, key='assets/${filename}', success_action_redirect='https://app.example/done')
    response = send(post, headers={'Origin': 'https://app.example'})
    assert response.status_code == 303, response.text
    assert response.headers['Access-Control-Allow-Origin'] == 'https://app.example'
    assert response.headers['Location'].startswith('https://app.example/done?bucket=post-uploads&key=assets%2Fpicture.png&etag=')
    assert s3.get_object(Bucket='post-uploads', Key='assets/picture.png')['Body'].read() == b'png'


def test_post_notification_uses_the_post_event(upload):
    from test_s3_notifications import configuration, records
    from test_sns import queue, messages
    s3, endpoint = upload
    if 'sqs' not in requests.get(endpoint + '/health', timeout=5).json()['services']:
        pytest.skip('Enable SQS for notification integration')
    sqs = boto3.client('sqs', endpoint_url=endpoint, region_name='us-east-1',
        aws_access_key_id='123456789012', aws_secret_access_key='local')
    url, arn = queue(sqs, 'post-events')
    s3.put_bucket_notification_configuration(Bucket='post-uploads', NotificationConfiguration={
        'QueueConfigurations': [configuration(arn, events=['s3:ObjectCreated:Post'])]})
    messages(sqs, url)
    assert send(form(s3)).status_code == 204
    event = records(sqs, url)[0]
    assert event['eventName'] == 'ObjectCreated:Post'
    assert event['s3']['object']['size'] == 3
