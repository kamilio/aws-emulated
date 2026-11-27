import os
import sqlite3

from test_s3_bucket_listing import client


def test_legacy_eu_location_constraint_uses_the_canonical_region(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_S3_BINARY"))
    for name, constraint, region in [("region-east", None, "us-east-1"),
                                     ("region-europe", "EU", "eu-west-1"),
                                     ("region-west", "us-west-2", "us-west-2")]:
        api = client(endpoint, region=region)
        arguments = {"CreateBucketConfiguration": {"LocationConstraint": constraint}} if constraint else {}
        api.create_bucket(Bucket=name, **arguments)
        assert api.head_bucket(Bucket=name)["BucketRegion"] == region
        assert api.get_bucket_location(Bucket=name)["LocationConstraint"] == (None if region == "us-east-1" else region)
        assert [bucket["Name"] for bucket in api.list_buckets(BucketRegion=region)["Buckets"]] == [name]


def test_old_eu_bucket_metadata_migrates_without_changing_objects_or_uploads(emulator):
    binary = os.environ.get("AWS_MOCK_S3_BINARY")
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint, region="eu-west-1")
    bucket = "existing-europe"
    api.create_bucket(Bucket=bucket, CreateBucketConfiguration={"LocationConstraint": "eu-west-1"})
    api.put_bucket_tagging(Bucket=bucket, Tagging={"TagSet": [{"Key": "Environment", "Value": "development"}]})
    api.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})
    version = api.put_object(Bucket=bucket, Key="saved", Body=b"persistent object")["VersionId"]
    upload = api.create_multipart_upload(Bucket=bucket, Key="upload")["UploadId"]
    etag = api.upload_part(Bucket=bucket, Key="upload", UploadId=upload, PartNumber=1, Body=b"persistent part")["ETag"]
    created = api.list_buckets()["Buckets"][0]["CreationDate"]
    process.kill()
    process.wait(timeout=15)
    with sqlite3.connect(database) as db:
        db.execute("UPDATE s3_buckets SET region='EU' WHERE name=?", (bucket,))
    emulator(executable=binary)
    assert api.head_bucket(Bucket=bucket)["BucketRegion"] == "eu-west-1"
    assert api.get_bucket_location(Bucket=bucket)["LocationConstraint"] == "eu-west-1"
    assert api.list_buckets(BucketRegion="eu-west-1")["Buckets"] == [{"Name": bucket, "CreationDate": created, "BucketRegion": "eu-west-1"}]
    assert api.get_bucket_tagging(Bucket=bucket)["TagSet"] == [{"Key": "Environment", "Value": "development"}]
    assert api.get_object(Bucket=bucket, Key="saved", VersionId=version)["Body"].read() == b"persistent object"
    api.complete_multipart_upload(Bucket=bucket, Key="upload", UploadId=upload, MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": etag}]})
    assert api.get_object(Bucket=bucket, Key="upload")["Body"].read() == b"persistent part"
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT region FROM s3_buckets WHERE name=?", (bucket,)).fetchone()[0] == "eu-west-1"
