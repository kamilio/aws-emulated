import base64
import hashlib
import zlib

import pytest
import requests
from botocore.exceptions import ClientError
from test_sns import client


def crc32(body): return base64.b64encode(zlib.crc32(body).to_bytes(4, 'big')).decode()


def test_default_sdk_multipart_checksum_survives_restart(emulator, name):
    process, endpoint, _ = emulator(); s3 = client(endpoint, 's3')
    s3.create_bucket(Bucket=name)
    upload = s3.create_multipart_upload(Bucket=name, Key='default')['UploadId']
    process.kill(); process.wait(timeout=10); emulator()
    body = b'ordinary boto3 multipart upload'
    part = s3.upload_part(Bucket=name, Key='default', UploadId=upload, PartNumber=1, Body=body)
    listed = s3.list_parts(Bucket=name, Key='default', UploadId=upload)['Parts'][0]
    assert listed['ETag'] == part['ETag']
    assert listed['ChecksumCRC64NVME'] == part['ChecksumCRC64NVME']
    completed = s3.complete_multipart_upload(Bucket=name, Key='default', UploadId=upload, MultipartUpload={'Parts': [{'PartNumber': 1, 'ETag': part['ETag']}]})
    value = s3.get_object(Bucket=name, Key='default', ChecksumMode='ENABLED')
    assert value['Body'].read() == body
    assert value['ChecksumCRC64NVME'] == completed['ChecksumCRC64NVME']
    assert value['ChecksumType'] == 'FULL_OBJECT'


def test_wrong_individual_checksum_cannot_replace_part(emulator, name):
    _, endpoint, _ = emulator(); s3 = client(endpoint, 's3')
    s3.create_bucket(Bucket=name)
    upload = s3.create_multipart_upload(Bucket=name, Key='checksums')['UploadId']
    body = b'original part'
    part = s3.upload_part(Bucket=name, Key='checksums', UploadId=upload, PartNumber=1, Body=body, ChecksumCRC32=crc32(body))
    for checksum in ['ChecksumCRC32', 'ChecksumCRC32C', 'ChecksumSHA1', 'ChecksumSHA256']:
        with pytest.raises(ClientError, match='BadDigest'):
            s3.upload_part(Bucket=name, Key='checksums', UploadId=upload, PartNumber=1, Body=b'changed', **{checksum: base64.b64encode(b'wrong digest').decode()})
    assert s3.list_parts(Bucket=name, Key='checksums', UploadId=upload)['Parts'][0]['ETag'] == part['ETag']
    s3.complete_multipart_upload(Bucket=name, Key='checksums', UploadId=upload, MultipartUpload={'Parts': [{'PartNumber': 1, 'ETag': part['ETag']}]})
    assert s3.get_object(Bucket=name, Key='checksums')['Body'].read() == body


def test_explicit_upload_algorithm_and_concrete_checksum_precedence(emulator, name):
    _, endpoint, _ = emulator(); s3 = client(endpoint, 's3')
    s3.create_bucket(Bucket=name)
    upload = s3.create_multipart_upload(Bucket=name, Key='explicit', ChecksumAlgorithm='SHA256')['UploadId']
    body = b'matching concrete checksum'
    with pytest.raises(ClientError, match='InvalidArgument'):
        s3.upload_part(Bucket=name, Key='explicit', UploadId=upload, PartNumber=1, Body=body, ChecksumCRC32=crc32(body))
    url = f'{endpoint}/{name}/explicit'
    params = {'uploadId': upload, 'partNumber': '1'}
    sha256 = base64.b64encode(hashlib.sha256(body).digest()).decode()
    response = requests.put(url, params=params, data=body, headers={'x-amz-sdk-checksum-algorithm': 'CRC32', 'x-amz-checksum-sha256': sha256}, timeout=5)
    assert response.status_code == 200, response.text
    assert response.headers['x-amz-checksum-sha256'] == sha256
    # A helper hint alone has no checksum to validate.
    response = requests.put(url, params=params, data=b'wrong', headers={'x-amz-sdk-checksum-algorithm': 'SHA256'}, timeout=5)
    assert response.status_code == 400
    assert s3.list_parts(Bucket=name, Key='explicit', UploadId=upload)['Parts'][0]['ChecksumSHA256'] == sha256


def test_legacy_upload_schema_retains_parts_and_algorithm_constraint(emulator, name):
    import sqlite3
    process, endpoint, database = emulator(); s3 = client(endpoint, 's3')
    s3.create_bucket(Bucket=name)
    upload = s3.create_multipart_upload(Bucket=name, Key='legacy', ChecksumAlgorithm='SHA256')['UploadId']
    part = s3.upload_part(Bucket=name, Key='legacy', UploadId=upload, PartNumber=1, Body=b'saved part', ChecksumAlgorithm='SHA256')
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('ALTER TABLE s3_uploads DROP COLUMN algorithm_explicit')
    emulator()
    assert s3.list_parts(Bucket=name, Key='legacy', UploadId=upload)['Parts'][0]['ETag'] == part['ETag']
    with pytest.raises(ClientError, match='InvalidArgument'):
        s3.upload_part(Bucket=name, Key='legacy', UploadId=upload, PartNumber=1, Body=b'wrong algorithm', ChecksumCRC32=crc32(b'wrong algorithm'))
    s3.complete_multipart_upload(Bucket=name, Key='legacy', UploadId=upload, MultipartUpload={'Parts': [{'PartNumber': 1, 'ETag': part['ETag'], 'ChecksumSHA256': part['ChecksumSHA256']}]})
    assert s3.get_object(Bucket=name, Key='legacy')['Body'].read() == b'saved part'


def test_completion_rejects_wrong_part_digest_mode_and_algorithm_without_losing_upload(emulator, name):
    _, endpoint, _ = emulator(); s3 = client(endpoint, 's3')
    s3.create_bucket(Bucket=name)
    upload = s3.create_multipart_upload(Bucket=name, Key='complete')['UploadId']
    body = b'completion integrity'
    part = s3.upload_part(Bucket=name, Key='complete', UploadId=upload, PartNumber=1, Body=body)
    selected = {'PartNumber': 1, 'ETag': part['ETag']}
    for changes, part_changes, code in [
        ({}, {'ChecksumCRC32': crc32(b'wrong')}, 'InvalidPart'),
        ({'ChecksumType': 'COMPOSITE'}, {}, 'InvalidRequest'),
        ({'ChecksumSHA256': base64.b64encode(hashlib.sha256(body).digest()).decode()}, {}, 'BadDigest'),
        ({'MpuObjectSize': len(body) + 1}, {}, 'InvalidRequest'),
    ]:
        with pytest.raises(ClientError, match=code):
            s3.complete_multipart_upload(Bucket=name, Key='complete', UploadId=upload, MultipartUpload={'Parts': [selected | part_changes]}, **changes)
        assert s3.list_parts(Bucket=name, Key='complete', UploadId=upload)['Parts'][0]['ETag'] == part['ETag']
    s3.complete_multipart_upload(Bucket=name, Key='complete', UploadId=upload, MultipartUpload={'Parts': [selected]}, MpuObjectSize=len(body))
    assert s3.get_object(Bucket=name, Key='complete')['Body'].read() == body


def test_composite_completion_requires_part_checksums_and_accepts_checksum_without_suffix(emulator, name):
    _, endpoint, _ = emulator(); s3 = client(endpoint, 's3')
    s3.create_bucket(Bucket=name)
    upload = s3.create_multipart_upload(Bucket=name, Key='composite', ChecksumAlgorithm='SHA256')['UploadId']
    body = b'composite integrity'
    part = s3.upload_part(Bucket=name, Key='composite', UploadId=upload, PartNumber=1, Body=body, ChecksumAlgorithm='SHA256')
    selected = {'PartNumber': 1, 'ETag': part['ETag']}
    with pytest.raises(ClientError, match='InvalidRequest'):
        s3.complete_multipart_upload(Bucket=name, Key='composite', UploadId=upload, MultipartUpload={'Parts': [selected]})
    selected['ChecksumSHA256'] = part['ChecksumSHA256']
    checksum = base64.b64encode(hashlib.sha256(hashlib.sha256(body).digest()).digest()).decode()
    with pytest.raises(ClientError, match='BadDigest'):
        s3.complete_multipart_upload(Bucket=name, Key='composite', UploadId=upload, MultipartUpload={'Parts': [selected]}, ChecksumSHA256=checksum + '-2')
    completed = s3.complete_multipart_upload(Bucket=name, Key='composite', UploadId=upload, MultipartUpload={'Parts': [selected]}, ChecksumSHA256=checksum)
    assert completed['ChecksumSHA256'] == checksum + '-1'


def test_object_and_version_listings_report_each_stored_checksum(emulator, name):
    _, endpoint, _ = emulator()
    s3 = client(endpoint, "s3")
    s3.create_bucket(Bucket=name)
    s3.put_bucket_versioning(Bucket=name, VersioningConfiguration={'Status':'Enabled'})
    full = s3.put_object(Bucket=name, Key='data', Body=b'original', ChecksumAlgorithm='CRC32')['VersionId']
    upload = s3.create_multipart_upload(Bucket=name, Key='data', ChecksumAlgorithm='SHA256')['UploadId']
    part = s3.upload_part(Bucket=name, Key='data', UploadId=upload, PartNumber=1, Body=b'new version', ChecksumAlgorithm='SHA256')
    completed = s3.complete_multipart_upload(Bucket=name, Key='data', UploadId=upload, MultipartUpload={'Parts':[{'PartNumber':1,'ETag':part['ETag'],'ChecksumSHA256':part['ChecksumSHA256']}]})
    for listing in [s3.list_objects, s3.list_objects_v2]:
        item, = listing(Bucket=name)['Contents']
        assert item['ChecksumAlgorithm'] == ['SHA256'] and item['ChecksumType'] == 'COMPOSITE'
    versions = {v['VersionId']:v for v in s3.list_object_versions(Bucket=name)['Versions']}
    assert versions[full]['ChecksumAlgorithm'] == ['CRC32'] and versions[full]['ChecksumType'] == 'FULL_OBJECT'
    assert versions[completed['VersionId']]['ChecksumAlgorithm'] == ['SHA256']
    assert versions[completed['VersionId']]['ChecksumType'] == 'COMPOSITE'
    s3.delete_object(Bucket=name, Key='data')
    marker, = s3.list_object_versions(Bucket=name)['DeleteMarkers']
    assert 'ChecksumAlgorithm' not in marker and 'ChecksumType' not in marker
