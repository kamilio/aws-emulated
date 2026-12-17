"""Directory bucket listings include pending upload prefixes, never pending objects."""
import boto3
import pytest
from botocore import UNSIGNED
from botocore.config import Config
from botocore.exceptions import ClientError

from test_s3_rename import directory_bucket


@pytest.fixture
def directory_client(directory_bucket):
    endpoint, _ = directory_bucket
    return boto3.client(
        "s3", endpoint_url=endpoint, region_name="us-east-1",
        config=Config(
            signature_version=UNSIGNED, retries={"max_attempts": 0},
            s3={"addressing_style": "path", "disable_s3_express_session_auth": True},
        ),
    )


def test_pending_upload_prefixes_are_unique_and_page_across_restart(
    directory_client, directory_bucket, emulator,
):
    api = directory_client
    _, bucket = directory_bucket
    for key in ["root/live", "root/shared/complete"]:
        api.put_object(Bucket=bucket, Key=key, Body=b"stored")
    pending = ["root/pending/one", "root/pending/two", "root/shared/pending",
               "root/other/deep/part", "root/uncommitted", "outside/part"]
    for key in pending:
        api.create_multipart_upload(Bucket=bucket, Key=key)

    arguments = dict(Bucket=bucket, Prefix="root/", Delimiter="/", MaxKeys=1)
    entries = []
    tokens = set()
    for index in range(5):
        page = api.list_objects_v2(**arguments)
        contents = [item["Key"] for item in page.get("Contents", [])]
        prefixes = [item["Prefix"] for item in page.get("CommonPrefixes", [])]
        assert page["KeyCount"] == len(contents) + len(prefixes) == 1
        entries.extend(contents + prefixes)
        if not page["IsTruncated"]:
            break
        token = page["NextContinuationToken"]
        assert token not in tokens
        tokens.add(token)
        arguments["ContinuationToken"] = token
        if index == 0:
            emulator.stop()
            emulator()
    else:
        pytest.fail("directory listing did not terminate")
    assert len(entries) == 4
    assert set(entries) == {"root/live", "root/pending/", "root/shared/", "root/other/"}
    flat = api.list_objects_v2(Bucket=bucket, Prefix="root/")
    assert {item["Key"] for item in flat["Contents"]} == {"root/live", "root/shared/complete"}
    assert not flat.get("CommonPrefixes")
    nested = api.list_objects_v2(Bucket=bucket, Prefix="root/other/", Delimiter="/")
    assert nested["CommonPrefixes"] == [{"Prefix": "root/other/deep/"}]
    assert not nested.get("Contents")
    for key in pending:
        with pytest.raises(ClientError) as missing:
            api.get_object(Bucket=bucket, Key=key)
        assert missing.value.response["Error"]["Code"] == "NoSuchKey"


def test_aborting_and_completing_uploads_update_prefixes(directory_client, directory_bucket, emulator):
    api = directory_client
    _, bucket = directory_bucket
    uploads = {}
    for key in ["aborted/one", "aborted/two", "completed/object"]:
        uploads[key] = api.create_multipart_upload(Bucket=bucket, Key=key)["UploadId"]
    for key in ["aborted/one", "aborted/two"]:
        api.abort_multipart_upload(Bucket=bucket, Key=key, UploadId=uploads[key])
        listing = api.list_objects_v2(Bucket=bucket, Delimiter="/")
        expected = {"completed/", "aborted/"} if key.endswith("one") else {"completed/"}
        assert {item["Prefix"] for item in listing["CommonPrefixes"]} == expected
        assert not listing.get("Contents")
    key = "completed/object"
    part = api.upload_part(Bucket=bucket, Key=key, UploadId=uploads[key], PartNumber=1, Body=b"complete")
    api.complete_multipart_upload(
        Bucket=bucket, Key=key, UploadId=uploads[key],
        MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": part["ETag"]}]},
    )
    emulator.stop()
    emulator()
    listing = api.list_objects_v2(Bucket=bucket, Delimiter="/")
    assert listing["CommonPrefixes"] == [{"Prefix": "completed/"}]
    assert not listing.get("Contents")
    assert [item["Key"] for item in api.list_objects_v2(Bucket=bucket)["Contents"]] == [key]
    assert api.get_object(Bucket=bucket, Key=key)["Body"].read() == b"complete"
    api.delete_object(Bucket=bucket, Key=key)
    empty = api.list_objects_v2(Bucket=bucket, Delimiter="/")
    assert not empty.get("Contents") and not empty.get("CommonPrefixes")
    api.delete_bucket(Bucket=bucket)


@pytest.mark.parametrize("arguments", [
    {"StartAfter": "key"}, {"Delimiter": ":"}, {"Prefix": "unterminated"},
])
def test_directory_listing_rejects_unsupported_parameters(directory_client, directory_bucket, arguments):
    _, bucket = directory_bucket
    with pytest.raises(ClientError) as rejected:
        directory_client.list_objects_v2(Bucket=bucket, **arguments)
    assert rejected.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400


@pytest.mark.parametrize("operation", ["list_objects", "list_object_versions"])
def test_directory_bucket_rejects_legacy_and_version_listings(directory_client, directory_bucket, operation):
    _, bucket = directory_bucket
    with pytest.raises(ClientError) as rejected:
        getattr(directory_client, operation)(Bucket=bucket)
    assert rejected.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400


def test_directory_bucket_cannot_be_deleted_with_pending_uploads(directory_client, directory_bucket, emulator):
    api = directory_client
    _, bucket = directory_bucket
    key = "pending"
    upload = api.create_multipart_upload(Bucket=bucket, Key=key)["UploadId"]
    for restart in (False, True):
        if restart:
            emulator.stop()
            emulator()
        assert not api.list_objects_v2(Bucket=bucket).get("Contents")
        with pytest.raises(ClientError) as blocked:
            api.delete_bucket(Bucket=bucket)
        assert blocked.value.response["ResponseMetadata"]["HTTPStatusCode"] == 409
        assert blocked.value.response["Error"]["Code"] == "BucketNotEmpty"
    api.abort_multipart_upload(Bucket=bucket, Key=key, UploadId=upload)
    assert api.delete_bucket(Bucket=bucket)["ResponseMetadata"]["HTTPStatusCode"] == 204


def test_directory_upload_marker_resumes_duplicate_keys_after_abort_and_restart(
    directory_client, directory_bucket, emulator,
):
    api = directory_client
    _, bucket = directory_bucket
    args = dict(Bucket=bucket, Prefix="root/", Delimiter="/", MaxUploads=1)
    keys = ["root/a", "root/a", "root/group/a", "root/group/b", "root/z"]
    uploads = [(key, api.create_multipart_upload(Bucket=bucket, Key=key)["UploadId"]) for key in keys]
    page = api.list_multipart_uploads(**args)
    first = page["Uploads"][0]
    marker = page["NextKeyMarker"]
    assert marker != first["Key"] and "NextUploadIdMarker" not in page
    api.abort_multipart_upload(Bucket=bucket, Key=first["Key"], UploadId=first["UploadId"])
    emulator.stop()
    emulator()
    for bad in [dict(KeyMarker="root/a"), dict(KeyMarker=marker, Prefix="other/"),
                dict(KeyMarker=marker, UploadIdMarker=first["UploadId"])]:
        with pytest.raises(ClientError) as rejected:
            api.list_multipart_uploads(**{**args, **bad})
        assert rejected.value.response["Error"]["Code"] == "InvalidArgument"
    seen = {first["UploadId"]}
    groups = []
    for _ in range(3):
        page = api.list_multipart_uploads(**args, KeyMarker=marker)
        assert page["KeyMarker"] == marker
        assert "NextUploadIdMarker" not in page
        groups.extend(p["Prefix"] for p in page.get("CommonPrefixes", []))
        seen.update(item["UploadId"] for item in page.get("Uploads", []))
        marker = page.get("NextKeyMarker")
    assert not page["IsTruncated"] and marker is None
    assert groups == ["root/group/"]
    assert seen == {upload for key, upload in uploads if not key.startswith("root/group/")}
