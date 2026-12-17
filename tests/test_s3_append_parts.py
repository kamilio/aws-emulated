"""Directory-bucket append preserves multipart boundaries and enforces the part limit."""
from xml.etree import ElementTree

import requests

from test_s3_multipart_checksums import crc32
from test_s3_rename import directory_bucket


def test_append_after_multipart_preserves_parts_and_updates_full_checksum(directory_bucket):
    endpoint, bucket = directory_bucket
    url = f"{endpoint}/{bucket}/multipart"
    bodies = [b"a" * (5 * 1024 * 1024), b"last multipart part"]
    initiated = requests.post(
        url + "?uploads",
        headers={"x-amz-checksum-algorithm": "CRC32", "x-amz-checksum-type": "FULL_OBJECT"},
        timeout=5,
    )
    assert initiated.status_code == 200, initiated.text
    upload = ElementTree.fromstring(initiated.content).findtext("{*}UploadId")
    parts = []
    for number, body in enumerate(bodies, 1):
        part = requests.put(
            url, params={"uploadId": upload, "partNumber": number}, data=body,
            headers={"x-amz-checksum-crc32": crc32(body)}, timeout=5,
        )
        assert part.status_code == 200, part.text
        parts.append(
            f"<Part><PartNumber>{number}</PartNumber><ETag>{part.headers['ETag']}</ETag>"
            f"<ChecksumCRC32>{crc32(body)}</ChecksumCRC32></Part>"
        )
    original = b"".join(bodies)
    completed = requests.post(
        url, params={"uploadId": upload},
        data="<CompleteMultipartUpload>" + "".join(parts) + "</CompleteMultipartUpload>",
        headers={"x-amz-checksum-crc32": crc32(original), "x-amz-checksum-type": "FULL_OBJECT"},
        timeout=5,
    )
    assert completed.status_code == 200, completed.text
    assert ElementTree.fromstring(completed.content).findtext("{*}ChecksumCRC32") == crc32(original)
    bodies.append(b"appended part")
    appended = requests.put(
        url, data=bodies[-1],
        headers={"x-amz-write-offset-bytes": str(len(original)), "x-amz-checksum-crc32": crc32(bodies[-1])},
        timeout=5,
    )
    assert appended.status_code == 200, appended.text
    assert appended.headers["x-amz-object-size"] == str(sum(map(len, bodies)))
    whole = requests.get(url, headers={"x-amz-checksum-mode": "ENABLED"}, timeout=5)
    assert whole.status_code == 200, whole.text
    assert whole.content == b"".join(bodies)
    assert whole.headers["x-amz-checksum-crc32"] == crc32(whole.content)
    assert whole.headers["x-amz-checksum-type"] == "FULL_OBJECT"
    offset = 0
    for number, body in enumerate(bodies, 1):
        part = requests.get(url, params={"partNumber": number}, timeout=5)
        assert part.status_code == 206, part.text
        assert part.content == body
        assert part.headers["x-amz-mp-parts-count"] == "3"
        assert part.headers["Content-Range"] == f"bytes {offset}-{offset + len(body) - 1}/{len(whole.content)}"
        offset += len(body)
    rejected = requests.put(
        url, data=b"bad checksum",
        headers={"x-amz-write-offset-bytes": str(offset), "x-amz-checksum-crc32": crc32(b"different")},
        timeout=5,
    )
    assert rejected.status_code == 400, rejected.text
    assert ElementTree.fromstring(rejected.content).findtext("Code") == "BadDigest"
    unchanged = requests.get(url, headers={"x-amz-checksum-mode": "ENABLED"}, timeout=5)
    assert unchanged.content == whole.content
    assert unchanged.headers["ETag"] == whole.headers["ETag"]
    assert unchanged.headers["x-amz-checksum-crc32"] == whole.headers["x-amz-checksum-crc32"]
    assert requests.get(url, params={"partNumber": 3}, timeout=5).headers["x-amz-mp-parts-count"] == "3"
    assert requests.get(url, params={"partNumber": 4}, timeout=5).status_code == 416


def test_part_limit_rejects_append_and_copy_resets_count(directory_bucket):
    endpoint, bucket = directory_bucket
    url = f"{endpoint}/{bucket}/at-limit"
    body = b"x" * 10000
    with requests.Session() as session:
        for offset in range(10000):
            uploaded = session.put(url, data=b"x", headers={
                "x-amz-write-offset-bytes": str(offset), "x-amz-checksum-crc32": crc32(b"x"),
            }, timeout=5)
            assert uploaded.status_code == 200, uploaded.text
            assert int(uploaded.headers["x-amz-object-size"]) == offset + 1
    last = requests.get(url, params={"partNumber": 10000}, timeout=5)
    assert last.status_code == 206, last.text
    assert last.content == b"x"
    assert last.headers["x-amz-mp-parts-count"] == "10000"
    rejected = requests.put(
        url, data=b"y", headers={"x-amz-write-offset-bytes": "10000", "x-amz-checksum-crc32": crc32(b"y")}, timeout=5,
    )
    assert rejected.status_code == 400, rejected.text
    assert ElementTree.fromstring(rejected.content).findtext("Code") == "TooManyParts"
    unchanged = requests.get(url, headers={"x-amz-checksum-mode": "ENABLED"}, timeout=5)
    assert unchanged.status_code == 200
    assert unchanged.content == body
    assert unchanged.headers["ETag"] == uploaded.headers["ETag"]
    assert unchanged.headers["x-amz-checksum-crc32"] == crc32(body)
    copied_url = f"{endpoint}/{bucket}/compacted"
    copied = requests.put(copied_url, headers={"x-amz-copy-source": f"/{bucket}/at-limit"}, timeout=5)
    assert copied.status_code == 200, copied.text
    appended = requests.put(
        copied_url, data=b"y", headers={"x-amz-write-offset-bytes": "10000", "x-amz-checksum-crc32": crc32(b"y")}, timeout=5,
    )
    assert appended.status_code == 200, appended.text
    whole = requests.get(copied_url, headers={"x-amz-checksum-mode": "ENABLED"}, timeout=5)
    assert whole.status_code == 200
    assert whole.content == body + b"y"
    assert whole.headers["x-amz-checksum-crc32"] == crc32(body + b"y")
    for number, expected in [(1, body), (2, b"y")]:
        part = requests.get(copied_url, params={"partNumber": number}, timeout=5)
        assert part.status_code == 206, part.text
        assert part.content == expected
        assert part.headers["x-amz-mp-parts-count"] == "2"
    original = requests.get(url, params={"partNumber": 10000}, timeout=5)
    assert original.content == b"x"
    assert original.headers["x-amz-mp-parts-count"] == "10000"


def test_sparse_multipart_completion_cannot_replace_appendable_object(directory_bucket):
    endpoint, bucket = directory_bucket
    url = f"{endpoint}/{bucket}/sparse"
    first = requests.put(url, data=b"initial", headers={"x-amz-write-offset-bytes": "0"}, timeout=5)
    assert first.status_code == 200
    upload = requests.post(url + "?uploads", timeout=5)
    upload_id = ElementTree.fromstring(upload.content).findtext("{*}UploadId")
    part = requests.put(url, params={"uploadId": upload_id, "partNumber": 2}, data=b"second", timeout=5)
    assert part.status_code == 200
    complete = requests.post(url, params={"uploadId": upload_id}, timeout=5,
        data=f"<CompleteMultipartUpload><Part><PartNumber>2</PartNumber><ETag>{part.headers['ETag']}</ETag></Part></CompleteMultipartUpload>")
    assert complete.status_code == 400
    assert ElementTree.fromstring(complete.content).findtext("Code") == "InvalidPartOrder"
    assert requests.delete(url, params={"uploadId": upload_id}, timeout=5).status_code == 204
    appended = requests.put(url, data=b" plus", headers={"x-amz-write-offset-bytes": "7"}, timeout=5)
    assert appended.status_code == 200, appended.text
    assert requests.get(url, timeout=5).content == b"initial plus"


def test_append_rollback_and_repeated_conditions(directory_bucket, tmp_path):
    import sqlite3

    endpoint, bucket = directory_bucket
    url = f"{endpoint}/{bucket}/atomic"
    first = requests.put(url, data=b"before", timeout=5)
    headers = {"x-amz-write-offset-bytes": "6", "If-Match": first.headers["ETag"]}
    with sqlite3.connect(tmp_path / "state.sqlite") as db:
        db.execute("CREATE TRIGGER fail_append BEFORE UPDATE OF body ON s3_objects BEGIN SELECT RAISE(ABORT,'rollback'); END")
    assert requests.put(url, headers=headers, data=b" after", timeout=5).status_code == 500
    with sqlite3.connect(tmp_path / "state.sqlite") as db:
        assert db.execute("SELECT count(*) FROM s3_object_parts").fetchone() == (0,)
        db.execute("DROP TRIGGER fail_append")
    assert requests.get(url, timeout=5).content == b"before"
    assert requests.put(url, headers=headers, data=b" after", timeout=5).status_code == 200
    headers["x-amz-write-offset-bytes"] = "12"
    assert requests.put(url, headers=headers, data=b" stale", timeout=5).status_code == 412
    assert requests.get(url, timeout=5).content == b"before after"
