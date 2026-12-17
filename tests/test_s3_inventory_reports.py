import concurrent.futures
import csv
import gzip
import hashlib
import io
import json
import sqlite3
import time
from datetime import datetime, timezone
from urllib.parse import unquote

import pytest
from test_sns import client


def setup(emulator):
    process, endpoint, state = emulator()
    s3 = client(endpoint,'s3')
    s3.create_bucket(Bucket='inventory-source')
    s3.create_bucket(Bucket='inventory-destination')
    return process,s3,state


def configure(s3, identifier='daily', versions='Current', frequency='Daily', optional=None, prefix=None, encryption=None):
    destination={'Bucket':'arn:aws:s3:::inventory-destination','Prefix':'reports','Format':'CSV'}
    if encryption is not None:destination['Encryption']=encryption
    config={'Id':identifier,'IsEnabled':True,'IncludedObjectVersions':versions,'Schedule':{'Frequency':frequency},'Destination':{'S3BucketDestination':destination}}
    if optional is not None:config['OptionalFields']=optional
    if prefix is not None:config['Filter']={'Prefix':prefix}
    s3.put_bucket_inventory_configuration(Bucket='inventory-source',Id=identifier,InventoryConfiguration=config)
    return config


def wait(predicate):
    end=time.monotonic()+25
    while time.monotonic()<end:
        result=predicate()
        if result:return result
        time.sleep(.03)
    raise AssertionError('inventory report did not reach expected checkpoint')


def scalar(state,query,args=()):
    with sqlite3.connect(state) as db:
        row=db.execute(query,args).fetchone()
        return row[0] if row else None


def report(s3,identifier='daily'):
    prefix=f'reports/inventory-source/{identifier}/'
    keys=wait(lambda:[row['Key'] for row in s3.list_objects_v2(Bucket='inventory-destination',Prefix=prefix).get('Contents',[]) if row['Key'].endswith('/manifest.json')])
    key=sorted(keys)[-1]
    def read(key):return s3.get_object(Bucket='inventory-destination',Key=key)['Body'].read()
    body=read(key); manifest=json.loads(body)
    assert read(key.removesuffix('json')+'checksum').decode()==hashlib.md5(body).hexdigest()
    assert manifest['sourceBucket']=='inventory-source'
    assert manifest['destinationBucket']=='arn:aws:s3:::inventory-destination'
    assert manifest['version']=='2016-11-30' and manifest['fileFormat']=='CSV'
    created=datetime.fromtimestamp(int(manifest['creationTimestamp'])/1000,timezone.utc)
    assert created.strftime('%Y-%m-%dT%H-%MZ') in key
    columns=manifest['fileSchema'].split(', ')
    rows=[]
    for file in manifest['files']:
        compressed=read(file['key'])
        assert file['size']==len(compressed) and file['MD5checksum']==hashlib.md5(compressed).hexdigest()
        rows.extend(dict(zip(columns,row,strict=True)) for row in csv.reader(io.StringIO(gzip.decompress(compressed).decode())))
    symlink=prefix+'hive/dt='+created.strftime('%Y-%m-%d-%H-%M')+'/symlink.txt'
    assert read(symlink).decode().splitlines()==['s3://inventory-destination/'+file['key'] for file in manifest['files']]
    return manifest,rows


def test_inventory_current_all_versions_prefix_and_metadata(emulator):
    _,s3,_=setup(emulator)
    source='inventory-source'
    s3.put_bucket_versioning(Bucket=source,VersioningConfiguration={'Status':'Enabled'})
    key='keep/a +é.csv'
    old=s3.put_object(Bucket=source,Key=key,Body=b'old')['VersionId']
    new=s3.put_object(Bucket=source,Key=key,Body=b'new-value',StorageClass='STANDARD_IA')['VersionId']
    deleted=s3.put_object(Bucket=source,Key='keep/deleted',Body=b'gone')['VersionId']
    marker=s3.delete_object(Bucket=source,Key='keep/deleted')['VersionId']
    s3.put_object(Bucket=source,Key='keep/literal%25',Body=b'x')
    s3.put_object(Bucket=source,Key='skip/object',Body=b'excluded')
    upload=s3.create_multipart_upload(Bucket=source,Key='keep/multipart')['UploadId']
    etag=s3.upload_part(Bucket=source,Key='keep/multipart',UploadId=upload,PartNumber=1,Body=b'part-data')['ETag']
    s3.complete_multipart_upload(Bucket=source,Key='keep/multipart',UploadId=upload,MultipartUpload={'Parts':[{'ETag':etag,'PartNumber':1}]})
    optional=['EncryptionStatus','IsMultipartUploaded','ETag','Size','StorageClass','LastModifiedDate']
    configure(s3,identifier='all',versions='All',optional=optional,prefix='keep/')
    configure(s3,identifier='current',optional=optional,prefix='keep/')
    manifest,rows=report(s3,'all')
    assert manifest['fileSchema']=='Bucket, Key, VersionId, IsLatest, IsDeleteMarker, Size, LastModifiedDate, ETag, StorageClass, IsMultipartUploaded, EncryptionStatus'
    assert len(rows)==6 and all(row['Bucket']==source for row in rows)
    versions={row['VersionId']:row for row in rows}
    assert versions[old]['IsLatest']=='false' and versions[old]['Size']=='3'
    assert versions[new]['IsLatest']=='true' and versions[new]['Size']=='9' and versions[new]['StorageClass']=='STANDARD_IA'
    assert versions[deleted]['IsDeleteMarker']=='false' and versions[marker]['IsDeleteMarker']=='true'
    assert versions[marker]['IsLatest']=='true' and versions[marker]['Size']==versions[marker]['ETag']==''
    assert unquote(versions[new]['Key'])==key and versions[new]['Key']!=key
    assert versions[new]['EncryptionStatus']=='SSE-S3'
    assert datetime.fromisoformat(versions[new]['LastModifiedDate'])==s3.head_object(Bucket=source,Key=key)['LastModified']
    _,current=report(s3,'current')
    assert {unquote(row['Key']) for row in current}=={key,'keep/literal%25','keep/multipart'}
    assert all('VersionId' not in row for row in current)
    assert next(row for row in current if unquote(row['Key'])=='keep/multipart')['IsMultipartUploaded']=='true'


@pytest.mark.parametrize('frequency,period',[('Daily',86400),('Weekly',604800)])
def test_empty_inventory_and_periodic_schedule(emulator,frequency,period):
    _,s3,state=setup(emulator)
    configure(s3,frequency=frequency)
    first,rows=report(s3)
    assert rows==[] and len(first['files'])==1 and first['fileSchema']=='Bucket, Key'
    first_run=scalar(state,"SELECT last_run FROM s3_inventory WHERE id='daily'")
    next_run=scalar(state,"SELECT next_run FROM s3_inventory WHERE id='daily'")
    assert period<=next_run-first_run<=period+3
    s3.put_object(Bucket='inventory-source',Key='new',Body=b'new')
    with sqlite3.connect(state) as db:db.execute("UPDATE s3_inventory SET next_run=0 WHERE id='daily'")
    wait(lambda:(scalar(state,"SELECT last_run FROM s3_inventory WHERE id='daily'") or 0)>first_run)
    second,rows=report(s3)
    assert len(rows)==1 and rows[0]['Key']=='new'
    assert second['files'][0]['key']!=first['files'][0]['key']


def test_inventory_checkpoint_restart_keeps_metadata_snapshot_and_versions(emulator):
    process,s3,state=setup(emulator)
    s3.put_bucket_versioning(Bucket='inventory-destination',VersioningConfiguration={'Status':'Enabled'})
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(lambda i:s3.put_object(Bucket='inventory-source',Key=f'object-{i:04}',Body=b'x'),range(600)))
    with sqlite3.connect(state) as db:
        db.executescript("CREATE TRIGGER pause_inventory BEFORE UPDATE OF cursor ON s3_inventory_reports WHEN OLD.part>=1 BEGIN SELECT RAISE(ABORT,'pause after first part'); END;")
    configure(s3,optional=['Size'])
    wait(lambda:scalar(state,"SELECT part FROM s3_inventory_reports WHERE configuration_id='daily'")==1)
    s3.delete_object(Bucket='inventory-source',Key='object-0000')
    s3.put_object(Bucket='inventory-source',Key='object-0001',Body=b'changed after snapshot')
    s3.put_object(Bucket='inventory-source',Key='later',Body=b'later')
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(state) as db:
        db.execute('DROP TRIGGER pause_inventory')
        db.execute("UPDATE s3_inventory SET next_run=0 WHERE id='daily'")
    emulator()
    manifest,rows=report(s3)
    assert len(rows)==600 and {row['Key'] for row in rows}=={f'object-{i:04}' for i in range(600)}
    assert {row['Size'] for row in rows}=={'1'} and len(manifest['files'])==3
    versions=s3.list_object_versions(Bucket='inventory-destination')['Versions']
    assert len(versions)==len({row['Key'] for row in versions})
    assert scalar(state,'SELECT count(*) FROM s3_inventory_report_items')==0


def test_inventory_manifest_failure_rolls_back_objects_and_retries(emulator):
    process,s3,state=setup(emulator)
    s3.put_object(Bucket='inventory-source',Key='original',Body=b'abc')
    with sqlite3.connect(state) as db:
        db.executescript("CREATE TRIGGER reject_inventory_manifest BEFORE INSERT ON s3_objects WHEN NEW.key LIKE '%/manifest.json' BEGIN SELECT RAISE(ABORT,'injected inventory manifest failure'); END;")
    configure(s3)
    wait(lambda:scalar(state,"SELECT last_error FROM s3_inventory WHERE id='daily'"))
    assert not s3.list_objects_v2(Bucket='inventory-destination').get('Contents')
    assert scalar(state,'SELECT cursor FROM s3_inventory_reports')==0
    assert scalar(state,'SELECT files FROM s3_inventory_reports')=='[]'
    s3.delete_object(Bucket='inventory-source',Key='original')
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(state) as db:
        db.execute('DROP TRIGGER reject_inventory_manifest')
        db.execute("UPDATE s3_inventory SET next_run=0 WHERE id='daily'")
    emulator()
    _,rows=report(s3)
    assert [row['Key'] for row in rows]==['original']
    assert scalar(state,"SELECT last_error FROM s3_inventory WHERE id='daily'") is None


def test_explicit_sse_s3_report_overrides_destination_default(emulator):
    _,s3,_=setup(emulator)
    # No KMS key or service is needed: the explicit inventory SSES3 setting wins.
    s3.put_bucket_encryption(Bucket='inventory-destination',ServerSideEncryptionConfiguration={'Rules':[{'ApplyServerSideEncryptionByDefault':{'SSEAlgorithm':'aws:kms'}}]})
    configure(s3,encryption={'SSES3':{}})
    manifest,_=report(s3)
    for entry in s3.list_objects_v2(Bucket='inventory-destination')['Contents']:
        assert s3.head_object(Bucket='inventory-destination',Key=entry['Key'])['ServerSideEncryption']=='AES256'


def test_unavailable_destination_does_not_block_other_reports(emulator):
    _,s3,state=setup(emulator)
    s3.put_object(Bucket='inventory-source',Key='one',Body=b'x')
    good=configure(s3)
    broken=json.loads(json.dumps(good));broken['Id']='broken'
    broken['Destination']['S3BucketDestination']['Bucket']='arn:aws:s3:::missing-destination'
    s3.put_bucket_inventory_configuration(Bucket='inventory-source',Id='broken',InventoryConfiguration=broken)
    _,rows=report(s3)
    assert [row['Key'] for row in rows]==['one']
    wait(lambda:scalar(state,"SELECT last_error FROM s3_inventory WHERE id='broken'"))
    s3.create_bucket(Bucket='missing-destination')
    with sqlite3.connect(state) as db:db.execute("UPDATE s3_inventory SET next_run=0 WHERE id='broken'")
    wait(lambda:scalar(state,"SELECT last_run FROM s3_inventory WHERE id='broken'"))
    assert scalar(state,"SELECT last_error FROM s3_inventory WHERE id='broken'") is None
