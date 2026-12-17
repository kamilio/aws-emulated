"""Conditional S3 deletes preserve objects whose preconditions do not match."""
from datetime import datetime, timedelta, timezone

import pytest
from botocore.exceptions import ClientError

from test_s3_directory_listing import directory_client
from test_s3_rename import directory_bucket


@pytest.mark.parametrize("fields", [
    ("IfMatchSize",),
    ("IfMatchLastModifiedTime",),
    ("IfMatchSize", "IfMatchLastModifiedTime"),
    ("IfMatch", "IfMatchSize", "IfMatchLastModifiedTime"),
])
def test_delete_matching_conditions(directory_client, directory_bucket, fields):
    api = directory_client
    _, bucket = directory_bucket
    api.put_object(Bucket=bucket, Key="matching", Body=b"payload")
    stored = api.head_object(Bucket=bucket, Key="matching")
    conditions = {
        "IfMatch": stored["ETag"],
        "IfMatchSize": stored["ContentLength"],
        "IfMatchLastModifiedTime": stored["LastModified"],
    }
    response = api.delete_object(
        Bucket=bucket, Key="matching", **{field: conditions[field] for field in fields},
    )
    assert response["ResponseMetadata"]["HTTPStatusCode"] == 204
    with pytest.raises(ClientError) as error:
        api.get_object(Bucket=bucket, Key="matching")
    assert error.value.response["Error"]["Code"] == "NoSuchKey"


@pytest.mark.parametrize("mismatch", ["IfMatch", "IfMatchSize", "IfMatchLastModifiedTime"])
def test_delete_one_mismatching_condition_preserves_object(
    directory_client, directory_bucket, mismatch,
):
    api = directory_client
    _, bucket = directory_bucket
    api.put_object(Bucket=bucket, Key="retained", Body=b"payload", Metadata={"keep": "yes"})
    stored = api.head_object(Bucket=bucket, Key="retained")
    conditions = {
        "IfMatch": stored["ETag"],
        "IfMatchSize": stored["ContentLength"],
        "IfMatchLastModifiedTime": stored["LastModified"],
    }
    conditions[mismatch] = {
        "IfMatch": '"wrong"',
        "IfMatchSize": stored["ContentLength"] + 1,
        "IfMatchLastModifiedTime": stored["LastModified"] - timedelta(seconds=1),
    }[mismatch]
    with pytest.raises(ClientError) as error:
        api.delete_object(Bucket=bucket, Key="retained", **conditions)
    assert error.value.response["ResponseMetadata"]["HTTPStatusCode"] == 412
    assert error.value.response["Error"]["Code"] == "PreconditionFailed"
    retained = api.get_object(Bucket=bucket, Key="retained")
    assert retained["Body"].read() == b"payload"
    assert retained["Metadata"] == {"keep": "yes"}
    assert retained["ETag"] == stored["ETag"]
    assert retained["LastModified"] == stored["LastModified"]


@pytest.mark.parametrize("conditions", [
    {"IfMatchSize": 123},
    {"IfMatchLastModifiedTime": datetime(2000, 1, 1, tzinfo=timezone.utc)},
    {"IfMatchSize": 123, "IfMatchLastModifiedTime": datetime(2000, 1, 1, tzinfo=timezone.utc)},
])
def test_delete_absent_object_with_directory_conditions(directory_client, directory_bucket, conditions):
    _, bucket = directory_bucket
    response = directory_client.delete_object(Bucket=bucket, Key="absent", **conditions)
    assert response["ResponseMetadata"]["HTTPStatusCode"] == 204


@pytest.mark.parametrize("conditions", [
    {"IfMatchSize": 7},
    {"IfMatchLastModifiedTime": datetime(2000, 1, 1, tzinfo=timezone.utc)},
])
def test_ordinary_bucket_rejects_directory_delete_conditions(directory_client, name, conditions):
    api = directory_client
    api.create_bucket(Bucket=name)
    api.put_object(Bucket=name, Key="retained", Body=b"payload")
    with pytest.raises(ClientError) as error:
        api.delete_object(Bucket=name, Key="retained", **conditions)
    assert error.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
    assert api.get_object(Bucket=name, Key="retained")["Body"].read() == b"payload"


@pytest.mark.parametrize("quiet", [False, True])
@pytest.mark.parametrize("bucket_kind,field", [
    ("directory", "ETag"),
    ("ordinary", "ETag"),
    ("directory", "Size"),
    ("directory", "LastModifiedTime"),
    ("directory", "all"),
])
def test_delete_objects_mixed_conditions(directory_client, directory_bucket, name, quiet, bucket_kind, field):
    api = directory_client
    _, bucket = directory_bucket
    if bucket_kind == "ordinary":
        bucket = name
        api.create_bucket(Bucket=bucket)
    for key in ("matching", "retained", "unconditional"):
        api.put_object(Bucket=bucket, Key=key, Body=b"payload")
    matching = api.head_object(Bucket=bucket, Key="matching")
    retained = api.head_object(Bucket=bucket, Key="retained")
    good = {
        "ETag": matching["ETag"],
        "Size": matching["ContentLength"],
        "LastModifiedTime": matching["LastModified"],
    }
    bad = {
        "ETag": '"wrong"',
        "Size": retained["ContentLength"] + 1,
        "LastModifiedTime": retained["LastModified"] - timedelta(seconds=1),
    }
    fields = ("ETag", "Size", "LastModifiedTime") if field == "all" else (field,)
    response = api.delete_objects(Bucket=bucket, Delete={
        "Quiet": quiet,
        "Objects": [
            {"Key": "matching", **{item: good[item] for item in fields}},
            {"Key": "retained", **{item: bad[item] for item in fields}},
            {"Key": "unconditional"},
            {"Key": "absent"},
        ],
    })
    assert response["ResponseMetadata"]["HTTPStatusCode"] == 200
    assert [(item["Key"], item["Code"]) for item in response["Errors"]] == [
        ("retained", "PreconditionFailed"),
    ]
    assert {item["Key"] for item in response.get("Deleted", [])} == (
        set() if quiet else {"matching", "unconditional", "absent"}
    )
    for key in ("matching", "unconditional", "absent"):
        with pytest.raises(ClientError) as error:
            api.get_object(Bucket=bucket, Key=key)
        assert error.value.response["Error"]["Code"] == "NoSuchKey"
    remaining = api.get_object(Bucket=bucket, Key="retained")
    assert remaining["Body"].read() == b"payload"
    assert remaining["ETag"] == retained["ETag"]
    assert remaining["LastModified"] == retained["LastModified"]
