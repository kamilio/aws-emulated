"""Trackerless metadata only: no trackers, peer clients or distribution servers are contacted."""
import hashlib
import sqlite3

import pytest
import requests
from test_sns import client
from test_s3_bucket_acl import rejected


def bdecode(data):
    """Independent strict bencode decoder, including canonical dictionary key order."""
    position = 0
    def read():
        nonlocal position
        kind = data[position:position+1]
        if kind == b'i':
            end = data.index(b'e',position)
            raw = data[position+1:end]
            value = int(raw)
            assert str(value).encode() == raw
            position = end+1
            return value
        if kind in [b'd',b'l']:
            position += 1
            result = {} if kind == b'd' else []
            previous = None
            while data[position:position+1] != b'e':
                key = read()
                if kind == b'd':
                    assert isinstance(key,bytes) and (previous is None or previous < key)
                    previous = key
                    result[key] = read()
                else:
                    result.append(key)
            position += 1
            return result
        end = data.index(b':',position)
        length = int(data[position:end])
        assert str(length).encode() == data[position:end]
        position = end+1+length
        value = data[end+1:position]
        assert len(value) == length
        return value
    value = read()
    assert position == len(data)
    return value


def verify(response, payload, filename):
    raw = response['Body'].read()
    headers = response['ResponseMetadata']['HTTPHeaders']
    assert headers['content-type'] == 'application/x-bittorrent'
    assert int(headers['content-length']) == len(raw)
    meta = bdecode(raw)
    # BEP5 allows trackerless torrents. The emulator doesn't implement AWS's tracker-backed distribution.
    assert meta[b'nodes'] == [] and b'announce' not in meta and b'announce-list' not in meta
    info = meta[b'info']
    assert info[b'name'] == filename.encode() and info[b'length'] == len(payload)
    length = info[b'piece length']
    assert length > 0 and length & (length-1) == 0
    assert info[b'pieces'] == b''.join(hashlib.sha1(payload[i:i+length]).digest() for i in range(0,len(payload),length))
    return raw


@pytest.mark.parametrize('size',[0,1,256*1024,256*1024+1,600*1024])
def test_native_torrent_piece_boundaries_and_utf8_names(emulator,size):
    _,endpoint,_ = emulator();api = client(endpoint,'s3')
    api.create_bucket(Bucket='torrent-bucket')
    payload = (bytes(range(256))*(size//256+1))[:size]
    key = 'folder/snow 雪.bin'
    api.put_object(Bucket='torrent-bucket',Key=key,Body=payload)
    verify(api.get_object_torrent(Bucket='torrent-bucket',Key=key),payload,'snow 雪.bin')
    assert api.get_object(Bucket='torrent-bucket',Key=key)['Body'].read() == payload


def test_torrent_latest_version_restart_and_missing_objects(emulator):
    process,endpoint,_ = emulator();api = client(endpoint,'s3');api.create_bucket(Bucket='torrent-bucket')
    api.put_bucket_versioning(Bucket='torrent-bucket',VersioningConfiguration={'Status':'Enabled'})
    api.put_object(Bucket='torrent-bucket',Key='file',Body=b'original')
    original = verify(api.get_object_torrent(Bucket='torrent-bucket',Key='file'),b'original','file')
    process.kill();process.wait(timeout=10);emulator()
    assert verify(api.get_object_torrent(Bucket='torrent-bucket',Key='file'),b'original','file') == original
    api.put_object(Bucket='torrent-bucket',Key='file',Body=b'replaced')
    assert verify(api.get_object_torrent(Bucket='torrent-bucket',Key='file'),b'replaced','file') != original
    api.delete_object(Bucket='torrent-bucket',Key='file')
    rejected('NoSuchKey',api.get_object_torrent,Bucket='torrent-bucket',Key='file')
    rejected('NoSuchKey',api.get_object_torrent,Bucket='torrent-bucket',Key='missing')
    rejected('NoSuchBucket',api.get_object_torrent,Bucket='absent-bucket',Key='file')


def test_torrent_storage_limits_and_rejected_mutations(emulator):
    _,endpoint,database = emulator();api = client(endpoint,'s3');api.create_bucket(Bucket='torrent-bucket')
    api.put_object(Bucket='torrent-bucket',Key='file',Body=b'data')
    uri = endpoint+'/torrent-bucket/file?torrent'
    assert requests.delete(uri,timeout=5).status_code == 405
    assert requests.put(uri,data=b'changed',timeout=5).status_code == 405
    assert requests.get(uri,headers={'Range':'bytes=0-1'},timeout=5).status_code == 400
    assert requests.get(uri+'&versionId=null',timeout=5).status_code == 400
    assert requests.get(uri,headers={'x-amz-server-side-encryption-customer-algorithm':'AES256'},timeout=5).status_code == 400
    assert api.get_object(Bucket='torrent-bucket',Key='file')['Body'].read() == b'data'
    # Exercise the size guard without allocating a five-GiB object on the test host.
    with sqlite3.connect(database) as db:db.execute("UPDATE s3_objects SET size=? WHERE key='file'",[5*1024**3])
    rejected('InvalidRequest',api.get_object_torrent,Bucket='torrent-bucket',Key='file')
    for storage in ['OUTPOSTS','EXPRESS_ONEZONE']:
        api.put_object(Bucket='torrent-bucket',Key=storage,Body=b'data',StorageClass=storage)
        rejected('NotImplemented',api.get_object_torrent,Bucket='torrent-bucket',Key=storage)
    api.put_object(Bucket='torrent-bucket',Key='archive',Body=b'archive data',StorageClass='GLACIER')
    rejected('InvalidObjectState',api.get_object_torrent,Bucket='torrent-bucket',Key='archive')
    api.restore_object(Bucket='torrent-bucket',Key='archive',RestoreRequest={'Days':1})
    verify(api.get_object_torrent(Bucket='torrent-bucket',Key='archive'),b'archive data','archive')


def test_kms_torrent_hashes_plaintext_not_ciphertext(emulator):
    _,endpoint,_ = emulator();api = client(endpoint,'s3');kms = client(endpoint,'kms')
    key = kms.create_key()['KeyMetadata']['Arn']
    api.create_bucket(Bucket='torrent-bucket')
    payload = b'plaintext-piece'*30000
    api.put_object(Bucket='torrent-bucket',Key='encrypted',Body=payload,ServerSideEncryption='aws:kms',SSEKMSKeyId=key)
    verify(api.get_object_torrent(Bucket='torrent-bucket',Key='encrypted'),payload,'encrypted')


def test_multipart_and_copy_torrents_hash_object_data(emulator):
    _,endpoint,_ = emulator();api = client(endpoint,'s3');api.create_bucket(Bucket='torrent-bucket')
    payload = b'multipart body'*30000
    upload = api.create_multipart_upload(Bucket='torrent-bucket',Key='multipart')['UploadId']
    part = api.upload_part(Bucket='torrent-bucket',Key='multipart',UploadId=upload,PartNumber=1,Body=payload)
    api.complete_multipart_upload(Bucket='torrent-bucket',Key='multipart',UploadId=upload,
        MultipartUpload={'Parts':[{'PartNumber':1,'ETag':part['ETag']}]})
    verify(api.get_object_torrent(Bucket='torrent-bucket',Key='multipart'),payload,'multipart')
    api.copy_object(Bucket='torrent-bucket',Key='copied',CopySource='torrent-bucket/multipart')
    verify(api.get_object_torrent(Bucket='torrent-bucket',Key='copied'),payload,'copied')
