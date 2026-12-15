import boto3
import pytest
from botocore.config import Config


@pytest.mark.parametrize("version", [1, 2])
def test_object_pages_preserve_prefixes_markers_and_latest_versions(emulator, version):
    _, endpoint, _ = emulator()
    api = boto3.client("s3", endpoint_url=endpoint, aws_access_key_id="test",
                       aws_secret_access_key="test", region_name="us-east-1",
                       config=Config(retries={"max_attempts": 0}))
    bucket = "object-page-semantics"
    api.create_bucket(Bucket=bucket)
    api.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})
    keys = ["before", "content/a", "content/a/child", "content/b/one", "content/b/two",
            "content/c", "content/d", "literal%/one", "literal_/one", "literal[/one",
            "unicode/é", "unicode/\U0010ffff/tail", "z-after"]
    for key in keys:
        api.put_object(Bucket=bucket, Key=key, Body=b"old")
        api.put_object(Bucket=bucket, Key=key, Body=b"latest")
    api.delete_object(Bucket=bucket, Key="content/d")
    api.put_object(Bucket=bucket, Key="content/deleted", Body=b"old")
    api.delete_object(Bucket=bucket, Key="content/deleted")
    method = api.list_objects_v2 if version == 2 else api.list_objects

    for prefix, delimiter, marker, expected in [
        ("content/", "", "", ["content/a", "content/a/child", "content/b/one", "content/b/two", "content/c"]),
        ("content/", "/", "", ["content/a", "content/a/", "content/b/", "content/c"]),
        ("content/", "/", "content/a/child", ["content/b/", "content/c"]),
        ("content/", "/", "content/b/", ["content/c"]),
        ("content/", "", "z", []),
        ("missing/", "", "", []),
        ("literal%/", "", "", ["literal%/one"]),
        ("literal_/", "", "", ["literal_/one"]),
        ("literal[/", "", "", ["literal[/one"]),
        ("unicode/", "", "", ["unicode/é", "unicode/\U0010ffff/tail"]),
    ]:
        arguments = dict(Bucket=bucket, Prefix=prefix, Delimiter=delimiter, MaxKeys=1)
        if marker:
            arguments["StartAfter" if version == 2 else "Marker"] = marker
        actual = []
        for _ in range(len(expected) + 1):
            page = method(**arguments)
            entries = [item["Key"] for item in page.get("Contents", [])]
            entries += [item["Prefix"] for item in page.get("CommonPrefixes", [])]
            assert len(entries) <= 1
            assert all(item["Size"] == 6 for item in page.get("Contents", []))
            actual += entries
            if not page["IsTruncated"]:
                break
            assert entries
            arguments["ContinuationToken" if version == 2 else "Marker"] = page[
                "NextContinuationToken" if version == 2 else "NextMarker"]
        else:
            pytest.fail("listing did not terminate")
        assert actual == expected

    empty = method(Bucket=bucket, Prefix="content/", MaxKeys=0)
    assert not empty["IsTruncated"] and not empty.get("Contents")

    first = method(Bucket=bucket, Prefix="content/", MaxKeys=1)
    assert first["Contents"][0]["Key"] == "content/a"
    api.delete_object(Bucket=bucket, Key="content/a")
    api.put_object(Bucket=bucket, Key="content/a/child", Body=b"new version")
    next_page = method(Bucket=bucket, Prefix="content/", MaxKeys=1, **{
        "ContinuationToken" if version == 2 else "Marker": first[
            "NextContinuationToken" if version == 2 else "NextMarker"]})
    assert next_page["Contents"][0]["Key"] == "content/a/child"
    assert next_page["Contents"][0]["Size"] == 11
