import re
from urllib.parse import quote

import boto3
import requests
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError


@pytest.fixture
def listing(emulator):
    process, endpoint, _ = emulator()
    s3 = boto3.client('s3', endpoint_url=endpoint, region_name='us-east-1', aws_access_key_id='test', aws_secret_access_key='test', config=Config(retries={'max_attempts': 0}))
    bucket = 'listing-pages'
    s3.create_bucket(Bucket=bucket)
    s3.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={'Status': 'Enabled'})
    return s3, bucket, process


def test_delete_each_version_page_and_resume_after_restart(listing, emulator):
    s3, bucket, process = listing
    versions = [s3.put_object(Bucket=bucket, Key='state', Body=str(i).encode())['VersionId'] for i in range(5)]
    first = s3.list_object_versions(Bucket=bucket, MaxKeys=2)
    assert [v['VersionId'] for v in first['Versions']] == versions[-1:-3:-1]
    s3.delete_objects(Bucket=bucket, Delete={'Objects': [{'Key': v['Key'], 'VersionId': v['VersionId']} for v in first['Versions']]})
    process.kill(); process.wait(timeout=10); emulator()
    remaining = []
    for page in s3.get_paginator('list_object_versions').paginate(Bucket=bucket, KeyMarker=first['NextKeyMarker'], VersionIdMarker=first['NextVersionIdMarker'], PaginationConfig={'PageSize': 1}):
        objects = [{'Key': v['Key'], 'VersionId': v['VersionId']} for v in page.get('Versions', [])]
        remaining.extend(v['VersionId'] for v in objects)
        if objects: s3.delete_objects(Bucket=bucket, Delete={'Objects': objects})
    assert remaining == versions[-3::-1]
    s3.delete_bucket(Bucket=bucket)


@pytest.mark.parametrize('operation', ['list_object_versions', 'list_multipart_uploads'])
def test_delimiter_counts_prefixes_once_and_paginates_without_duplicates(listing, operation):
    s3, bucket, _ = listing
    for key in ['a/one', 'a/two', 'b', 'b', 'c/one', 'z']:
        if operation == 'list_object_versions': s3.put_object(Bucket=bucket, Key=key, Body=b'data')
        else: s3.create_multipart_upload(Bucket=bucket, Key=key)
    member = 'Versions' if operation == 'list_object_versions' else 'Uploads'
    pages = list(s3.get_paginator(operation).paginate(Bucket=bucket, Delimiter='/', PaginationConfig={'PageSize': 1}))
    assert len(pages) == 5
    assert [p['Prefix'] for page in pages for p in page.get('CommonPrefixes', [])] == ['a/', 'c/']
    assert [p['Key'] for page in pages for p in page.get(member, [])] == ['b', 'b', 'z']
    assert all(len(page.get(member, [])) + len(page.get('CommonPrefixes', [])) == 1 for page in pages)
    assert [page['IsTruncated'] for page in pages] == [True, True, True, True, False]
    assert all(page['Delimiter'] == '/' for page in pages)
    result = getattr(s3, operation)(Bucket=bucket, Delimiter='/', KeyMarker='a/one')
    assert [p['Prefix'] for p in result.get('CommonPrefixes', [])] == ['c/']
    inside = getattr(s3, operation)(Bucket=bucket, Prefix='a/', Delimiter='/')
    assert [p['Key'] for p in inside[member]] == ['a/one', 'a/two']


def test_version_markers_and_url_encoded_keys(listing):
    s3, bucket, _ = listing
    key = 'space /snow ☃\x01'
    version = s3.put_object(Bucket=bucket, Key=key, Body=b'one')['VersionId']
    marker = s3.delete_object(Bucket=bucket, Key=key)['VersionId']
    result = s3.list_object_versions(Bucket=bucket, EncodingType='url', MaxKeys=1)
    assert result['EncodingType'] == 'url'
    assert result['DeleteMarkers'][0]['Key'] == 'space%20%2Fsnow%20%E2%98%83%01'
    assert result['NextKeyMarker'] == result['DeleteMarkers'][0]['Key']
    second = s3.list_object_versions(Bucket=bucket, KeyMarker=key, VersionIdMarker=marker, EncodingType='url')
    assert second['KeyMarker'] == result['NextKeyMarker']
    assert second['VersionIdMarker'] == marker
    assert second['Versions'][0]['VersionId'] == version
    assert second['Versions'][0]['IsLatest'] is False
    with pytest.raises(ClientError): s3.list_object_versions(Bucket=bucket, VersionIdMarker=version)


@pytest.mark.parametrize('operation', ['list_object_versions', 'list_multipart_uploads'])
def test_empty_pages_multichar_delimiters_and_encoding_validation(listing, operation):
    s3, bucket, _ = listing
    member = 'Versions' if operation == 'list_object_versions' else 'Uploads'
    maximum = 'MaxKeys' if operation == 'list_object_versions' else 'MaxUploads'
    for key in ['app::one', 'app::two', 'other']:
        if operation == 'list_object_versions': s3.put_object(Bucket=bucket, Key=key, Body=b'data')
        else: s3.create_multipart_upload(Bucket=bucket, Key=key)
    call = getattr(s3, operation)
    empty = call(Bucket=bucket, Delimiter='::', **{maximum: 0})
    assert empty['IsTruncated'] is False
    assert not empty.get(member) and not empty.get('CommonPrefixes')
    assert 'NextKeyMarker' not in empty
    result = call(Bucket=bucket, Delimiter='::', EncodingType='url')
    assert result['CommonPrefixes'] == [{'Prefix': 'app%3A%3A'}]
    assert result['Delimiter'] == '%3A%3A'
    assert [v['Key'] for v in call(Bucket=bucket, Delimiter='')[member]] == ['app::one', 'app::two', 'other']
    with pytest.raises(ClientError): call(Bucket=bucket, EncodingType='invalid')


def test_abort_each_upload_page_and_continue(listing, emulator):
    s3, bucket, process = listing
    uploads = [s3.create_multipart_upload(Bucket=bucket, Key='shared')['UploadId'] for _ in range(4)]
    pages = s3.get_paginator('list_multipart_uploads').paginate(Bucket=bucket, PaginationConfig={'PageSize': 1})
    seen = []
    for page in pages:
        item = page['Uploads'][0]
        seen.append(item['UploadId'])
        s3.abort_multipart_upload(Bucket=bucket, Key=item['Key'], UploadId=item['UploadId'])
        if len(seen) == 1:
            process.kill(); process.wait(timeout=10); emulator()
    assert seen == sorted(uploads)
    assert not s3.list_multipart_uploads(Bucket=bucket).get('Uploads')


def test_multipart_url_encoding_handles_xml_control_characters(listing):
    s3, bucket, _ = listing
    key = 'space /snow ☃\x01'
    # Initiation echoes the raw key in XML. Read its ID without asking an XML
    # parser to accept a control character; listing can request URL encoding.
    response = requests.post(s3.meta.endpoint_url + '/' + bucket + '/' + quote(key, safe=''), params={'uploads': ''}, timeout=5)
    assert response.status_code == 200
    upload = re.search(r'<UploadId>([^<]+)</UploadId>', response.text)[1]
    result = s3.list_multipart_uploads(Bucket=bucket, EncodingType='url')
    assert result['EncodingType'] == 'url'
    assert result['Uploads'][0]['Key'] == 'space%20%2Fsnow%20%E2%98%83%01'
    assert result['Uploads'][0]['UploadId'] == upload
