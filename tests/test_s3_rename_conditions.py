from datetime import timedelta
from email.utils import format_datetime, parsedate_to_datetime

import pytest
import requests

from test_s3_rename import directory_bucket


@pytest.mark.parametrize("side", ["source", "destination"])
@pytest.mark.parametrize("condition,matching,status", [
    ("if-match", True, 200),
    ("if-match", False, 412),
    ("if-none-match", True, 412),
    ("if-none-match", False, 200),
])
def test_rename_etag_conditions(directory_bucket, side, condition, matching, status):
    endpoint, bucket = directory_bucket
    source = f"{endpoint}/{bucket}/source"
    destination = f"{endpoint}/{bucket}/destination"
    for url, body in [(source, b"source body"), (destination, b"destination body")]:
        response = requests.put(url, data=body, timeout=5)
        assert response.status_code == 200, response.text
    target = source if side == "source" else destination
    etag = requests.head(target, timeout=5).headers["ETag"]
    header = f"x-amz-rename-source-{condition}" if side == "source" else condition
    response = requests.put(destination, params={"renameObject": ""}, headers={
        "x-amz-rename-source": "source",
        header: etag if matching else '"different-etag"',
    }, timeout=5)
    assert response.status_code == status, response.text
    if status == 412:
        assert "<Code>PreconditionFailed</Code>" in response.text
        assert requests.get(source, timeout=5).content == b"source body"
        assert requests.get(destination, timeout=5).content == b"destination body"
    else:
        assert requests.get(source, timeout=5).status_code == 404
        assert requests.get(destination, timeout=5).content == b"source body"


@pytest.mark.parametrize("side", ["source", "destination"])
@pytest.mark.parametrize("condition,offset,status", [
    ("if-modified-since", -60, 200),
    ("if-modified-since", 0, 412),
    ("if-modified-since", 60, 412),
    ("if-unmodified-since", -60, 412),
    ("if-unmodified-since", 0, 200),
    ("if-unmodified-since", 60, 200),
])
def test_rename_date_conditions(directory_bucket, side, condition, offset, status):
    endpoint, bucket = directory_bucket
    source = f"{endpoint}/{bucket}/source"
    destination = f"{endpoint}/{bucket}/destination"
    for url, body in [(source, b"source body"), (destination, b"destination body")]:
        response = requests.put(url, data=body, timeout=5)
        assert response.status_code == 200, response.text
    target = source if side == "source" else destination
    modified = parsedate_to_datetime(requests.head(target, timeout=5).headers["Last-Modified"])
    header = f"x-amz-rename-source-{condition}" if side == "source" else condition
    response = requests.put(destination, params={"renameObject": ""}, headers={
        "x-amz-rename-source": "source",
        header: format_datetime(modified + timedelta(seconds=offset), usegmt=True),
    }, timeout=5)
    assert response.status_code == status, response.text
    if status == 412:
        assert "<Code>PreconditionFailed</Code>" in response.text
        assert requests.get(source, timeout=5).content == b"source body"
        assert requests.get(destination, timeout=5).content == b"destination body"
    else:
        assert requests.get(source, timeout=5).status_code == 404
        assert requests.get(destination, timeout=5).content == b"source body"


@pytest.mark.parametrize("exists", [False, True])
def test_rename_destination_must_not_exist(directory_bucket, exists):
    endpoint, bucket = directory_bucket
    source = f"{endpoint}/{bucket}/source"
    destination = f"{endpoint}/{bucket}/destination"
    assert requests.put(source, data=b"source body", timeout=5).status_code == 200
    if exists:
        assert requests.put(destination, data=b"destination body", timeout=5).status_code == 200
    response = requests.put(destination, params={"renameObject": ""}, headers={
        "x-amz-rename-source": "source", "If-None-Match": "*",
    }, timeout=5)
    assert response.status_code == (412 if exists else 200), response.text
    if exists:
        assert "<Code>PreconditionFailed</Code>" in response.text
        assert requests.get(source, timeout=5).content == b"source body"
        assert requests.get(destination, timeout=5).content == b"destination body"
    else:
        assert requests.get(source, timeout=5).status_code == 404
        assert requests.get(destination, timeout=5).content == b"source body"


@pytest.mark.parametrize("side", ["source", "destination"])
@pytest.mark.parametrize("etag_condition,date_condition,offset,status", [
    ("if-match", "if-unmodified-since", -60, 200),
    ("if-none-match", "if-modified-since", -60, 412),
])
def test_rename_etag_condition_precedence(directory_bucket, side, etag_condition,
                                          date_condition, offset, status):
    endpoint, bucket = directory_bucket
    source = f"{endpoint}/{bucket}/source"
    destination = f"{endpoint}/{bucket}/destination"
    for url, body in [(source, b"source body"), (destination, b"destination body")]:
        response = requests.put(url, data=body, timeout=5)
        assert response.status_code == 200, response.text
    target = source if side == "source" else destination
    original = requests.head(target, timeout=5)
    modified = parsedate_to_datetime(original.headers["Last-Modified"])
    prefix = "x-amz-rename-source-" if side == "source" else ""
    response = requests.put(destination, params={"renameObject": ""}, headers={
        "x-amz-rename-source": "source",
        prefix + etag_condition: original.headers["ETag"],
        prefix + date_condition: format_datetime(modified + timedelta(seconds=offset), usegmt=True),
    }, timeout=5)
    assert response.status_code == status, response.text
    if status == 412:
        assert "<Code>PreconditionFailed</Code>" in response.text
        assert requests.get(source, timeout=5).content == b"source body"
        assert requests.get(destination, timeout=5).content == b"destination body"
    else:
        assert requests.get(source, timeout=5).status_code == 404
        assert requests.get(destination, timeout=5).content == b"source body"


def test_rename_missing_source_preserves_destination(directory_bucket):
    endpoint, bucket = directory_bucket
    destination = f"{endpoint}/{bucket}/destination"
    assert requests.put(destination, data=b"destination body", timeout=5).status_code == 200
    response = requests.put(destination, params={"renameObject": ""}, headers={
        "x-amz-rename-source": "missing",
    }, timeout=5)
    assert response.status_code == 404, response.text
    assert "<Code>NoSuchKey</Code>" in response.text
    assert requests.get(destination, timeout=5).content == b"destination body"


def test_rename_general_purpose_bucket_refuses_without_mutation(emulator, name):
    _, endpoint, _ = emulator()
    bucket = f"{endpoint}/{name}"
    assert requests.put(bucket, timeout=5).status_code == 200
    for key in ["source", "destination"]:
        assert requests.put(f"{bucket}/{key}", data=key.encode(), timeout=5).status_code == 200
    response = requests.put(f"{bucket}/destination", params={"renameObject": ""}, headers={
        "x-amz-rename-source": "source",
    }, timeout=5)
    assert response.status_code == 400, response.text
    assert "<Code>InvalidRequest</Code>" in response.text
    for key in ["source", "destination"]:
        assert requests.get(f"{bucket}/{key}", timeout=5).content == key.encode()


@pytest.mark.parametrize("source_key,destination_key", [
    ("source/", "destination"),
    ("source", "destination/"),
])
def test_rename_trailing_slash_refuses_without_mutation(directory_bucket, source_key, destination_key):
    endpoint, bucket = directory_bucket
    source = f"{endpoint}/{bucket}/{source_key}"
    destination = f"{endpoint}/{bucket}/{destination_key}"
    assert requests.put(source, data=b"source body", timeout=5).status_code == 200
    assert requests.put(destination, data=b"destination body", timeout=5).status_code == 200
    response = requests.put(destination, params={"renameObject": ""}, headers={
        "x-amz-rename-source": source_key,
    }, timeout=5)
    assert response.status_code == 400, response.text
    assert "<Code>InvalidRequest</Code>" in response.text
    assert requests.get(source, timeout=5).content == b"source body"
    assert requests.get(destination, timeout=5).content == b"destination body"
