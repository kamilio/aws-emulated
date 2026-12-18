from urllib.parse import urlencode

import pytest
import requests
from botocore.exceptions import ClientError
from test_s3_lifecycle import age, configure, rule, setup, stored


def test_s3_object_tagging_versions_counts_and_restart(emulator, name):
    process, endpoint, _ = emulator()
    s3 = setup(endpoint, name, 'Enabled')
    older = s3.put_object(Bucket=name, Key='key', Body=b'old', Tagging='kind=old')['VersionId']
    current = s3.put_object(Bucket=name, Key='key', Body=b'new', Tagging='kind=current')['VersionId']
    tags = [{'Key': 'kind', 'Value': 'updated'}, {'Key': 'label', 'Value': 'spaces + ü'}]
    result = s3.put_object_tagging(Bucket=name, Key='key', VersionId=older, Tagging={'TagSet': tags})
    assert result['VersionId'] == older
    response = s3.get_object_tagging(Bucket=name, Key='key', VersionId=older)
    assert response['VersionId'] == older
    assert response['TagSet'] == tags
    assert s3.get_object(Bucket=name, Key='key', VersionId=older)['TagCount'] == 2
    response = s3.get_object_tagging(Bucket=name, Key='key')
    assert response['VersionId'] == current
    assert response['TagSet'] == [{'Key': 'kind', 'Value': 'current'}]
    assert s3.get_object(Bucket=name, Key='key')['TagCount'] == 1
    process.kill(); process.wait(timeout=10); emulator()
    assert s3.get_object_tagging(Bucket=name, Key='key', VersionId=older)['TagSet'] == tags
    assert s3.get_object_tagging(Bucket=name, Key='key')['TagSet'] == [{'Key': 'kind', 'Value': 'current'}]
    assert s3.delete_object_tagging(Bucket=name, Key='key', VersionId=older)['VersionId'] == older
    assert s3.get_object_tagging(Bucket=name, Key='key', VersionId=older)['TagSet'] == []
    assert s3.get_object(Bucket=name, Key='key', VersionId=older).get('TagCount', 0) == 0
    assert s3.get_object(Bucket=name, Key='key')['TagCount'] == 1
    assert s3.delete_object_tagging(Bucket=name, Key='key')['VersionId'] == current
    assert s3.get_object_tagging(Bucket=name, Key='key')['TagSet'] == []
    assert s3.get_object(Bucket=name, Key='key').get('TagCount', 0) == 0
    assert {item['VersionId'] for item in s3.list_object_versions(Bucket=name)['Versions']} == {older, current}


def test_s3_object_tagging_changes_lifecycle_filter_without_changing_other_versions(emulator, name):
    _, endpoint, database = emulator()
    s3 = setup(endpoint, name, 'Enabled')
    older = s3.put_object(Bucket=name, Key='key', Body=b'old', Tagging='kind=keep')['VersionId']
    current = s3.put_object(Bucket=name, Key='key', Body=b'new', Tagging='kind=keep')['VersionId']
    configure(s3, name, rule(filter={'Tag': {'Key': 'kind', 'Value': 'expire'}}))
    s3.put_object_tagging(Bucket=name, Key='key', VersionId=older,
                          Tagging={'TagSet': [{'Key': 'kind', 'Value': 'expire'}]})
    assert 'Expiration' not in s3.get_object(Bucket=name, Key='key')
    s3.put_object_tagging(Bucket=name, Key='key',
                          Tagging={'TagSet': [{'Key': 'kind', 'Value': 'expire'}]})
    assert 'Expiration' in s3.get_object(Bucket=name, Key='key')
    s3.delete_object_tagging(Bucket=name, Key='key')
    assert 'Expiration' not in s3.get_object(Bucket=name, Key='key')
    age(database, name)
    assert s3.get_object(Bucket=name, Key='key')['Body'].read() == b'new'
    s3.put_object_tagging(Bucket=name, Key='key', VersionId=current,
                          Tagging={'TagSet': [{'Key': 'kind', 'Value': 'expire'}]})
    stored(database, name, 3)
    with pytest.raises(ClientError, match='NoSuchKey'):
        s3.get_object(Bucket=name, Key='key')
    assert s3.get_object(Bucket=name, Key='key', VersionId=older)['Body'].read() == b'old'
    assert s3.get_object_tagging(Bucket=name, Key='key', VersionId=older)['TagSet'] == [{'Key': 'kind', 'Value': 'expire'}]


def test_s3_object_tagging_copy_and_replace_use_selected_source_version(emulator, name):
    _, endpoint, _ = emulator()
    s3 = setup(endpoint, name, 'Enabled')
    older = s3.put_object(Bucket=name, Key='source', Body=b'old', Tagging='kind=old')['VersionId']
    s3.put_object(Bucket=name, Key='source', Body=b'new', Tagging='kind=current')
    for key, options, expected in [
        ('default', {}, [{'Key': 'kind', 'Value': 'old'}]),
        ('copy', {'TaggingDirective': 'COPY'}, [{'Key': 'kind', 'Value': 'old'}]),
        ('replace', {'TaggingDirective': 'REPLACE', 'Tagging': 'kind=replaced'}, [{'Key': 'kind', 'Value': 'replaced'}]),
        ('empty', {'TaggingDirective': 'REPLACE'}, []),
    ]:
        result = s3.copy_object(Bucket=name, Key=key,
                                CopySource={'Bucket': name, 'Key': 'source', 'VersionId': older}, **options)
        response = s3.get_object_tagging(Bucket=name, Key=key, VersionId=result['VersionId'])
        assert response['TagSet'] == expected
        obj = s3.get_object(Bucket=name, Key=key)
        assert obj['Body'].read() == b'old'
        assert obj.get('TagCount', 0) == len(expected)
    s3.delete_object_tagging(Bucket=name, Key='copy')
    assert s3.get_object_tagging(Bucket=name, Key='source', VersionId=older)['TagSet'] == [{'Key': 'kind', 'Value': 'old'}]
    assert s3.get_object_tagging(Bucket=name, Key='source')['TagSet'] == [{'Key': 'kind', 'Value': 'current'}]


@pytest.mark.parametrize('body', [
    '<Tagging><TagSet>',
    '<Tagging/>',
    '<Tagging><TagSet>wrong</TagSet></Tagging>',
    '<Tagging><TagSet/><TagSet/></Tagging>',
    '<Tagging><TagSet><Tag><Key>a</Key><Value>b</Value><Value>c</Value></Tag></TagSet></Tagging>',
    '<Tagging><TagSet><Tag><Key>a</Key><Value><nested/></Value></Tag></TagSet></Tagging>',
    '<Tagging><TagSet><Tag><Key>kind</Key></Tag></TagSet></Tagging>',
    '<Tagging><TagSet><Tag><Value>expire</Value></Tag></TagSet></Tagging>',
    '<Tagging><TagSet><Tag><Key>kind</Key><Value>expire</Value></Tag><Tag><Key>kind</Key><Value>keep</Value></Tag></TagSet></Tagging>',
])
def test_s3_object_tagging_malformed_xml_preserves_tags(emulator, name, body):
    _, endpoint, _ = emulator()
    s3 = setup(endpoint, name, 'Enabled')
    version = s3.put_object(Bucket=name, Key='key', Body=b'data', Tagging='kind=keep')['VersionId']
    response = requests.put(endpoint + '/' + name + '/key', params={'tagging': '', 'versionId': version},
                            data=body, timeout=5)
    assert response.status_code == 400, response.text
    assert s3.get_object_tagging(Bucket=name, Key='key', VersionId=version)['TagSet'] == [{'Key': 'kind', 'Value': 'keep'}]
    obj = s3.get_object(Bucket=name, Key='key', VersionId=version)
    assert obj['TagCount'] == 1
    assert obj['Body'].read() == b'data'


def test_suspended_bucket_tag_count_and_validation(emulator, name):
    _, endpoint, _ = emulator()
    s3 = setup(endpoint, name, 'Enabled')
    s3.put_bucket_versioning(Bucket=name, VersioningConfiguration={'Status': 'Suspended'})
    target = dict(Bucket=name, Key='key')
    s3.put_object(**target, Body=b'payload')
    tags = [{'Key': f'key{i}', 'Value': ''} for i in range(10)]
    assert s3.put_object_tagging(**target, Tagging={'TagSet': tags})['VersionId'] == 'null'
    assert s3.head_object(**target)['TagCount'] == 10
    assert s3.get_object(**target, Range='bytes=0-2')['TagCount'] == 10
    with pytest.raises(ClientError):
        s3.put_object_tagging(**target, Tagging={'TagSet': tags + [{'Key': 'extra', 'Value': 'x'}]})
    with pytest.raises(ClientError):
        s3.copy_object(Bucket=name, Key='invalid', CopySource=target, TaggingDirective='INVALID')
    assert s3.get_object_tagging(**target)['TagSet'] == tags
    assert s3.delete_object_tagging(**target)['VersionId'] == 'null'
    assert s3.head_object(**target).get('TagCount', 0) == 0


def test_tag_lengths_count_utf16_units_for_upload_and_tag_updates(emulator, name):
    _, endpoint, _ = emulator()
    s3 = setup(endpoint, name)
    target = dict(Bucket=name, Key='unicode')
    # A supplementary-plane letter occupies two UTF-16 code units.
    letter = chr(0x10400)
    valid = {'Key': letter * 64, 'Value': letter * 128}
    s3.put_object(**target, Body=b'original')
    s3.put_object_tagging(**target, Tagging={'TagSet': [valid]})
    for field in ['Key', 'Value']:
        invalid = dict(valid)
        invalid[field] += 'a'
        with pytest.raises(ClientError):
            s3.put_object_tagging(**target, Tagging={'TagSet': [invalid]})
        with pytest.raises(ClientError):
            s3.put_object(**target, Body=b'replacement', Tagging=urlencode({invalid['Key']: invalid['Value']}))
    assert s3.get_object_tagging(**target)['TagSet'] == [valid]
    assert s3.get_object(**target)['Body'].read() == b'original'
