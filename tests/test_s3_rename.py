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
