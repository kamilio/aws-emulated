import pytest
from botocore.exceptions import ClientError

from test_sns import client


@pytest.fixture
def bucket(emulator, name):
    _, endpoint, _ = emulator()
    api = client(endpoint, "s3")
    api.create_bucket(Bucket=name)
    return api, name


def test_existence_checks_distinguish_missing_keys_and_delete_markers(bucket):
    api, name = bucket
    api.put_bucket_versioning(Bucket=name, VersioningConfiguration={"Status": "Enabled"})
    api.put_object(Bucket=name, Key="hidden", Body=b"original")
    marker = api.delete_object(Bucket=name, Key="hidden")["VersionId"]
    for key, status in [("missing", 404), ("hidden", 412)]:
        with pytest.raises(ClientError) as error:
            api.delete_object(Bucket=name, Key=key, IfMatch="*")
        assert error.value.response["ResponseMetadata"]["HTTPStatusCode"] == status

    result = api.delete_objects(Bucket=name, Delete={"Objects": [
        {"Key": "missing", "ETag": "*"}, {"Key": "hidden", "ETag": "*"},
    ]})
    assert {e["Key"]: e["Code"] for e in result["Errors"]} == {
        "missing": "NoSuchKey", "hidden": "PreconditionFailed",
    }
    versions = api.list_object_versions(Bucket=name)
    assert [m["VersionId"] for m in versions["DeleteMarkers"]] == [marker]
    assert len(versions["Versions"]) == 1


def test_stale_bulk_delete_does_not_hide_replacement(bucket):
    api, name = bucket
    api.put_bucket_versioning(Bucket=name, VersioningConfiguration={"Status": "Enabled"})
    first = api.put_object(Bucket=name, Key="work", Body=b"old")
    current = api.put_object(Bucket=name, Key="work", Body=b"replacement")
    result = api.delete_objects(Bucket=name, Delete={"Objects": [
        {"Key": "work", "ETag": first["ETag"]},
    ]})
    assert result["Errors"][0]["Code"] == "PreconditionFailed"
    assert api.head_object(Bucket=name, Key="work")["VersionId"] == current["VersionId"]
    assert "DeleteMarkers" not in api.list_object_versions(Bucket=name)


def test_only_committed_deletes_notify_sqs(emulator, name):
    from test_s3_notifications import configuration, messages, queue, records

    _, endpoint, _ = emulator()
    api, sqs = client(endpoint, "s3"), client(endpoint, "sqs")
    api.create_bucket(Bucket=name)
    url, arn = queue(sqs, "conditional-deletes")
    api.put_bucket_notification_configuration(
        Bucket=name,
        NotificationConfiguration={"QueueConfigurations": [
            configuration(arn, events=["s3:ObjectRemoved:*"]),
        ]},
        SkipDestinationValidation=True,
    )
    for key in ["retained", "removed"]:
        api.put_object(Bucket=name, Key=key, Body=b"data")
    result = api.delete_objects(Bucket=name, Delete={"Quiet": True, "Objects": [
        {"Key": "retained", "ETag": '"stale"'},
        {"Key": "removed", "ETag": "*"},
    ]})
    assert result["Errors"][0]["Key"] == "retained"
    event, = records(sqs, url)
    assert event["eventName"] == "ObjectRemoved:Delete"
    assert event["s3"]["object"]["key"] == "removed"
    assert messages(sqs, url, wait=1) == []
