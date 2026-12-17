"""RenameObject moves directory-bucket objects through the native loopback endpoint."""
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from time import sleep
from urllib.parse import quote
from xml.etree import ElementTree

import pytest
import requests


@pytest.fixture
def directory_bucket(emulator, name):
    _, endpoint, _ = emulator()
    bucket = f"{name}--use1-az1--x-s3"
    response = requests.put(
        f"{endpoint}/{bucket}",
        data=(
            '<CreateBucketConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
            '<Location><Type>AvailabilityZone</Type><Name>use1-az1</Name></Location>'
            '<Bucket><DataRedundancy>SingleAvailabilityZone</DataRedundancy>'
            '<Type>Directory</Type></Bucket></CreateBucketConfiguration>'
        ),
        timeout=5,
    )
    assert response.status_code == 200, response.text
    return endpoint, bucket


def test_rename_preserves_object_overwrites_destination_and_survives_restart(directory_bucket, emulator):
    endpoint, bucket = directory_bucket
    source = "incoming/space + percent% snowman☃.bin"
    source_url = f"{endpoint}/{bucket}/{quote(source, safe='/')}"
    destination_url = f"{endpoint}/{bucket}/renamed.bin"
    body = b"\x00native rename\xff\r\n"
    headers = {
        "Content-Type": "application/octet-stream",
        "Cache-Control": "max-age=123",
        "Content-Disposition": 'attachment; filename="original.bin"',
        "x-amz-meta-purpose": "preserve-on-rename",
        "x-amz-meta-second": "another value",
        "x-amz-storage-class": "EXPRESS_ONEZONE",
    }
    assert requests.put(source_url, data=body, headers=headers, timeout=5).status_code == 200
    original = requests.head(source_url, timeout=5)
    assert original.status_code == 200
    assert requests.put(destination_url, data=b"replace me", timeout=5).status_code == 200
    # Make a newly assigned Last-Modified distinguishable from the source timestamp.
    sleep(1.1)
    renamed = requests.put(
        destination_url + "?renameObject",
        headers={"x-amz-rename-source": quote(source, safe="")},
        timeout=5,
    )
    assert renamed.status_code == 200, renamed.text
    for restart in (False, True):
        if restart:
            emulator.stop()
            emulator()
        missing = requests.get(source_url, timeout=5)
        assert missing.status_code == 404
        assert ElementTree.fromstring(missing.content).findtext("Code") == "NoSuchKey"
        destination = requests.get(destination_url, timeout=5)
        assert destination.status_code == 200
        assert destination.content == body
        for header in (*headers, "ETag", "Last-Modified", "Content-Length"):
            assert destination.headers[header] == original.headers[header]
        listing = requests.get(f"{endpoint}/{bucket}?list-type=2", timeout=5)
        assert listing.status_code == 200
        keys = ElementTree.fromstring(listing.content).findall("{*}Contents/{*}Key")
        assert [item.text for item in keys] == ["renamed.bin"]


def test_rename_token_replay_and_parameter_mismatch_survive_restart(directory_bucket, emulator):
    endpoint, bucket = directory_bucket
    source_url = f"{endpoint}/{bucket}/source"
    destination_url = f"{endpoint}/{bucket}/destination"
    headers = {"x-amz-rename-source": "source", "x-amz-client-token": "rename-replay-token"}
    assert requests.put(source_url, data=b"original", timeout=5).status_code == 200
    response = requests.put(destination_url + "?renameObject", headers=headers, timeout=5)
    assert response.status_code == 200, response.text
    for restart in (False, True):
        if restart:
            emulator.stop()
            emulator()
        response = requests.put(destination_url + "?renameObject", headers=headers, timeout=5)
        assert response.status_code == 200, response.text
        assert requests.get(source_url, timeout=5).status_code == 404
        assert requests.put(source_url, data=b"new source", timeout=5).status_code == 200
        response = requests.put(destination_url + "?renameObject", headers=headers, timeout=5)
        assert response.status_code == 200, response.text
        assert requests.get(source_url, timeout=5).content == b"new source"
        assert requests.get(destination_url, timeout=5).content == b"original"
        for url, changed in [
            (f"{endpoint}/{bucket}/other?renameObject", headers),
            (destination_url + "?renameObject", {**headers, "x-amz-rename-source": "other"}),
            (destination_url + "?renameObject", {**headers, "If-None-Match": "*"}),
        ]:
            response = requests.put(url, headers=changed, timeout=5)
            assert response.status_code == 400, response.text
            assert ElementTree.fromstring(response.content).findtext("Code") == "IdempotentParameterMismatch"
        assert requests.get(source_url, timeout=5).content == b"new source"
        assert requests.get(destination_url, timeout=5).content == b"original"
        assert requests.get(f"{endpoint}/{bucket}/other", timeout=5).status_code == 404
        assert requests.delete(source_url, timeout=5).status_code == 204


def test_concurrent_renames_of_one_source_have_one_winner(directory_bucket):
    endpoint, bucket = directory_bucket
    source_url = f"{endpoint}/{bucket}/source"
    assert requests.put(source_url, data=b"move once", timeout=5).status_code == 200
    barrier = Barrier(2)

    def rename(key):
        barrier.wait(timeout=5)
        return requests.put(
            f"{endpoint}/{bucket}/{key}?renameObject",
            headers={"x-amz-rename-source": "source", "x-amz-client-token": f"rename-{key}"},
            timeout=5,
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(rename, ["first", "second"]))
    assert sorted(response.status_code for response in results) == [200, 404]
    loser = next(response for response in results if response.status_code == 404)
    assert ElementTree.fromstring(loser.content).findtext("Code") == "NoSuchKey"
    assert requests.get(source_url, timeout=5).status_code == 404
    for key, response in zip(["first", "second"], results):
        stored = requests.get(f"{endpoint}/{bucket}/{key}", timeout=5)
        assert stored.status_code == response.status_code
        if response.status_code == 200:
            assert stored.content == b"move once"


def test_sdk_rename_multipart_and_failed_transaction_retry(emulator, name):
    import sqlite3

    import boto3
    from botocore import UNSIGNED
    from botocore.config import Config
    from botocore.exceptions import ClientError

    _, endpoint, database = emulator()
    api = boto3.client('s3', endpoint_url=endpoint, region_name='us-east-1',
                       config=Config(signature_version=UNSIGNED, retries={'max_attempts': 0},
                                     s3={'addressing_style': 'path', 'disable_s3_express_session_auth': True}))
    bucket = f'{name}--use1-az1--x-s3'
    config = dict(Location=dict(Type='AvailabilityZone', Name='use1-az1'),
                  Bucket=dict(Type='Directory', DataRedundancy='SingleAvailabilityZone'))
    api.create_bucket(Bucket=bucket, CreateBucketConfiguration=config)
    source = 'parts/source + 100%.txt'
    dest = 'complete/renamed.txt'
    upload = api.create_multipart_upload(Bucket=bucket, Key=source, ChecksumAlgorithm='CRC32', Metadata={'origin': 'multipart'})
    part = api.upload_part(Bucket=bucket, Key=source, UploadId=upload['UploadId'], PartNumber=1, ChecksumAlgorithm='CRC32', Body=b'contents')
    completed = api.complete_multipart_upload(Bucket=bucket, Key=source, UploadId=upload['UploadId'],
        MultipartUpload={'Parts': [dict(PartNumber=1, ETag=part['ETag'], ChecksumCRC32=part['ChecksumCRC32'])]})
    api.put_object(Bucket=bucket, Key=dest, Body=b'preserve')
    args = dict(Bucket=bucket, Key=dest, RenameSource=quote(source, safe='/'),
                SourceIfMatch=completed['ETag'], ClientToken='retry-transaction')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_move BEFORE UPDATE OF key ON s3_objects BEGIN SELECT RAISE(ABORT, 'fail move'); END")
    with pytest.raises(ClientError) as error:
        api.rename_object(**args)
    assert error.value.response['ResponseMetadata']['HTTPStatusCode'] == 500
    assert api.get_object(Bucket=bucket, Key=dest)['Body'].read() == b'preserve'
    assert api.get_object(Bucket=bucket, Key=source)['Body'].read() == b'contents'
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER fail_move')
    assert api.rename_object(**args)['ResponseMetadata']['HTTPStatusCode'] == 200
    moved = api.get_object(Bucket=bucket, Key=dest)
    assert moved['Body'].read() == b'contents'
    assert moved['StorageClass'] == 'EXPRESS_ONEZONE'
    assert moved['Metadata'] == {'origin': 'multipart'}
    assert moved['ETag'] == completed['ETag']
    assert [item['Key'] for item in api.list_objects_v2(Bucket=bucket)['Contents']] == [dest]
    api.delete_object(Bucket=bucket, Key=dest)
    api.delete_bucket(Bucket=bucket)
    # Recreating the same bucket name must not inherit the previous bucket's receipts.
    api.create_bucket(Bucket=bucket, CreateBucketConfiguration=config)
    with pytest.raises(ClientError) as missing:
        api.rename_object(**args)
    assert missing.value.response['Error']['Code'] == 'NoSuchKey'


def test_directory_bucket_zonal_requests_and_validation(directory_bucket):
    endpoint, bucket = directory_bucket
    host = {'Host': f'{bucket}.s3express-use1-az1.us-east-1.amazonaws.com'}
    source = f'{endpoint}/original.txt'
    dest = f'{endpoint}/renamed.txt'
    assert requests.put(source, headers=host, data=b'original', timeout=5).status_code == 200
    assert requests.head(source, headers=host, timeout=5).headers['x-amz-storage-class'] == 'EXPRESS_ONEZONE'
    assert requests.put(source, headers={**host, 'x-amz-storage-class': 'STANDARD'},
                        data=b'invalid', timeout=5).status_code == 400
    assert requests.put(f'{endpoint}/?versioning', headers=host, timeout=5,
                        data='<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>').status_code == 400
    rename = {**host, 'x-amz-rename-source': f'{bucket}/original.txt'}
    for token in ['x' * 65, 'invalid token']:
        assert requests.put(dest + '?renameObject', headers={**rename, 'x-amz-client-token': token},
                            timeout=5).status_code == 400
    assert requests.get(source, headers=host, timeout=5).content == b'original'
    assert requests.put(dest + '?renameObject', headers=rename, timeout=5).status_code == 200
    assert requests.get(dest, headers=host, timeout=5).content == b'original'
    assert requests.get(source, headers=host, timeout=5).status_code == 404


def test_copy_into_directory_bucket_and_retry_after_failed_condition(directory_bucket, name):
    endpoint, bucket = directory_bucket
    ordinary = f'{name}-ordinary'
    assert requests.put(f'{endpoint}/{ordinary}', timeout=5).status_code == 200
    payload = b'copied from a general purpose bucket'
    uploaded = requests.put(f'{endpoint}/{ordinary}/original', data=payload,
                            headers={'x-amz-storage-class': 'STANDARD_IA'}, timeout=5)
    assert uploaded.status_code == 200
    source = f'{endpoint}/{bucket}/copied'
    copied = requests.put(source, headers={'x-amz-copy-source': f'/{ordinary}/original'}, timeout=5)
    assert copied.status_code == 200, copied.text
    assert requests.head(source, timeout=5).headers['x-amz-storage-class'] == 'EXPRESS_ONEZONE'
    dest = f'{endpoint}/{bucket}/final'
    assert requests.put(dest, data=b'occupied', timeout=5).status_code == 200
    headers = {'x-amz-rename-source': 'copied', 'If-None-Match': '*', 'x-amz-client-token': 'retry'}
    assert requests.put(dest + '?renameObject', headers=headers, timeout=5).status_code == 412
    assert requests.delete(dest, timeout=5).status_code == 204
    assert requests.put(dest + '?renameObject', headers=headers, timeout=5).status_code == 200
    assert requests.get(dest, timeout=5).content == payload
    assert requests.get(source, timeout=5).status_code == 404
    assert requests.get(f'{endpoint}/{ordinary}/original', timeout=5).content == payload
