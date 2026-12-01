import gzip
import os
import sqlite3

import pytest
from test_rds import client, error
from test_firehose import create as create_firehose
from test_msk_logging import create, files, update, wait_message, paused, events
from test_msk_tls import active, settings, kafka_roundtrip
from test_msk_configuration_updates import broker_state, complete
from test_msk_metrics import wait


def configuration(prefix='direct', enabled=True, logs=True):
    sinks={'S3':{'Enabled':enabled,'Bucket':'broker-direct','Prefix':prefix},'Firehose':{'Enabled':enabled,'DeliveryStream':'events'}}
    if logs:sinks['CloudWatchLogs']={'Enabled':enabled,'LogGroup':'brokers'}
    return {'BrokerLogs':sinks}


def setup(endpoint, logs=True):
    s3,firehose=client(endpoint,'s3'),client(endpoint,'firehose')
    for bucket in ['broker-direct','broker-firehose','unwired']:
        s3.create_bucket(Bucket=bucket)
    create_firehose(firehose,'broker-firehose',Prefix='forwarded/')
    firehose.tag_delivery_stream(DeliveryStreamName='events',Tags=[{'Key':'LogDeliveryEnabled','Value':'true'}])
    if logs:client(endpoint,'logs').create_log_group(logGroupName='brokers')
    return s3,firehose


def contents(s3,bucket,prefix=''):
    result={}
    for page in s3.get_paginator('list_objects_v2').paginate(Bucket=bucket,Prefix=prefix):
        for entry in page.get('Contents',[]):
            item=s3.get_object(Bucket=bucket,Key=entry['Key']);data=item['Body'].read()
            result[entry['Key']]=gzip.decompress(data) if item.get('ContentEncoding')=='gzip' else data
    return result


def wait_s3(s3,bucket,message,prefix='',count=1):
    def found():
        data=contents(s3,bucket,prefix)
        total=sum(value.count(message) for value in data.values())
        if total:
            assert total==count,(bucket,message,total)
            return data
    return wait(found,timeout=30)


def append(database,arn,message):
    with files(database,arn)[0].open('ab') as output:output.write(message)


def test_native_destinations_independent_retries_retarget_restart_and_disable(emulator):
    binary=os.environ.get('AWS_MOCK_MSK_BINARY')
    process,endpoint,database=emulator(executable=binary);s3,firehose=setup(endpoint)
    logs=client(endpoint,'logs');logs.create_log_group(logGroupName='unwired')
    api,arn=create(endpoint,LoggingInfo=configuration());endpoints,info=active(api,arn)
    assert info['LoggingInfo']==configuration()
    original=broker_state(database)
    native=next(line for line in files(database,arn)[0].read_text().splitlines() if 'redpanda' in line.lower())
    wait_message(logs,'brokers',native,count=None)
    wait(lambda:any(native.encode() in data for data in contents(s3,'broker-direct').values()))
    wait(lambda:any(native.encode() in data for data in contents(s3,'broker-firehose').values()))
    keys=contents(s3,'broker-direct')
    assert keys and all(key.startswith('direct/AWSLogs/000000000000/KafkaBrokerLogs/us-east-1/logged-') and key.endswith('.log.gz') for key in keys)
    config=settings(endpoints['BootstrapBrokerStringTls'],database.with_suffix('.msk')/'ca.crt')
    kafka_roundtrip(config,'logging-traffic',b'real Kafka while all destinations stream')
    marker='native delivery λ\n'.encode();append(database,arn,marker)
    wait_s3(s3,'broker-direct',marker);wait_s3(s3,'broker-firehose',marker);wait_message(logs,'brokers',marker.decode().rstrip())
    with paused(database):
        def caught_up():
            size=files(database,arn)[0].stat().st_size
            with sqlite3.connect(database) as db:
                return db.execute('SELECT count(*) FROM msk_log_sources WHERE broker=0 AND offset=?',[size]).fetchone()[0]==3
        wait(caught_up)
        blanks=b'\n'*8192;append(database,arn,blanks)
        wait_s3(s3,'broker-direct',blanks);wait_s3(s3,'broker-firehose',blanks)
    # A failed S3 checkpoint rolls back its object, and does not stall the other destinations.
    with paused(database):
        with sqlite3.connect(database) as db:
            db.execute("CREATE TRIGGER fail_s3_checkpoint BEFORE UPDATE ON msk_log_sources WHEN NEW.kind='s3' AND NEW.destination=OLD.destination BEGIN SELECT RAISE(ABORT,'injected S3 checkpoint failure'); END")
        marker=b'pending while S3 fails\n';append(database,arn,marker)
        wait_message(logs,'brokers',marker.decode().rstrip());wait_s3(s3,'broker-firehose',marker)
        assert not any(marker in data for data in contents(s3,'broker-direct').values())
        complete(api,update(api,arn,LoggingInfo=configuration(prefix='retargeted')))
        with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_s3_checkpoint')
        wait_s3(s3,'broker-direct',marker,prefix='retargeted/')
        assert not any(marker in data for data in contents(s3,'broker-direct','direct/').values())
    # Firehose opt-in is checked again on delivery, including after the cluster was created.
    firehose.untag_delivery_stream(DeliveryStreamName='events',TagKeys=['LogDeliveryEnabled'])
    marker=b'pending while Firehose is untagged\n';append(database,arn,marker)
    wait_s3(s3,'broker-direct',marker);wait_message(logs,'brokers',marker.decode().rstrip())
    assert not any(marker in data for data in contents(s3,'broker-firehose').values())
    firehose.tag_delivery_stream(DeliveryStreamName='events',Tags=[{'Key':'LogDeliveryEnabled','Value':'true'}])
    wait_s3(s3,'broker-firehose',marker)
    assert broker_state(database)==original
    process.kill();process.wait(timeout=15);emulator(executable=binary);active(api,arn)
    append(database,arn,b'after native restart\n')
    for bucket in ['broker-direct','broker-firehose']:
        wait_s3(s3,bucket,b'after native restart\n');wait_s3(s3,bucket,marker)
    complete(api,update(api,arn,LoggingInfo=configuration(enabled=False)))
    with paused(database):
        append(database,arn,b'skipped while disabled\n')
        complete(api,update(api,arn,LoggingInfo=configuration(prefix='reenabled')))
        append(database,arn,b'after reenable\n')
        for bucket in ['broker-direct','broker-firehose']:
            wait_s3(s3,bucket,b'after reenable\n')
            assert not any(b'skipped while disabled' in data for data in contents(s3,bucket).values())
    assert not contents(s3,'unwired') and not events(logs,'unwired')
    # Deletion flushes an unfinished line before removing the native broker directory.
    append(database,arn,b'final unterminated output')
    api.delete_cluster(ClusterArn=arn)
    wait_s3(s3,'broker-direct',b'final unterminated output');wait_s3(s3,'broker-firehose',b'final unterminated output')
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM msk_log_sources').fetchone()[0]==0


def test_destination_validation_scope_and_atomic_update(emulator):
    _,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_MSK_BINARY'));s3,firehose=setup(endpoint,logs=False)
    api,arn=create(endpoint);_,initial=active(api,arn)
    for kind,value in [('S3',{'Enabled':True,'Bucket':'missing'}),('S3',{'Enabled':True}),('Firehose',{'Enabled':True,'DeliveryStream':'missing'})]:
        error('BadRequestException',update,api=api,arn=arn,LoggingInfo={'BrokerLogs':{kind:value}})
    firehose.untag_delivery_stream(DeliveryStreamName='events',TagKeys=['LogDeliveryEnabled'])
    error('BadRequestException',update,api=api,arn=arn,LoggingInfo=configuration(logs=False))
    firehose.tag_delivery_stream(DeliveryStreamName='events',Tags=[{'Key':'LogDeliveryEnabled','Value':'true'}])
    client(endpoint,'s3',account='111111111111').create_bucket(Bucket='foreign-broker-logs')
    client(endpoint,'s3',region='eu-west-1').create_bucket(Bucket='foreign-region-logs',CreateBucketConfiguration={'LocationConstraint':'eu-west-1'})
    for bucket in ['foreign-broker-logs','foreign-region-logs']:
        error('BadRequestException',update,api=api,arn=arn,LoggingInfo={'BrokerLogs':{'S3':{'Enabled':True,'Bucket':bucket}}})
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER reject_log_change BEFORE INSERT ON msk_operations BEGIN SELECT RAISE(ABORT,'injected change failure'); END")
    error('InternalError',update,api=api,arn=arn,LoggingInfo=configuration(logs=False))
    assert api.describe_cluster(ClusterArn=arn)['ClusterInfo']['CurrentVersion']==initial['CurrentVersion']
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT count(*) FROM msk_log_sources WHERE kind!='cloudWatchLogs' OR destination!='/aws/msk/logged'").fetchone()[0] == 0
        db.execute('DROP TRIGGER reject_log_change')
    complete(api,update(api,arn,LoggingInfo=configuration(prefix='/',logs=False)))
    append(database,arn,b'after valid configuration\n')
    direct=wait_s3(s3,'broker-direct',b'after valid configuration\n');wait_s3(s3,'broker-firehose',b'after valid configuration\n')
    assert all(key.startswith('/AWSLogs/') for key in direct)
    api.delete_cluster(ClusterArn=arn)


def test_legacy_cloudwatch_checkpoints_migrate_and_add_s3_without_replay(emulator):
    binary=os.environ.get('AWS_MOCK_MSK_BINARY')
    process,endpoint,database=emulator(executable=binary)
    s3,_=setup(endpoint);logs=client(endpoint,'logs')
    api,arn=create(endpoint,'brokers');active(api,arn)
    append(database,arn,b'committed before schema upgrade\n');wait_message(logs,'brokers','committed before schema upgrade')
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(database) as db:
        saved=db.execute('SELECT cluster_arn,broker,destination,file_identity,offset FROM msk_log_sources').fetchall()
        db.executescript("BEGIN; ALTER TABLE msk_log_sources RENAME TO current_sources; CREATE TABLE msk_log_sources(cluster_arn TEXT NOT NULL REFERENCES msk_clusters(arn) ON DELETE CASCADE,broker INTEGER NOT NULL,log_group TEXT NOT NULL,file_identity TEXT NOT NULL,offset INTEGER NOT NULL,PRIMARY KEY(cluster_arn,broker)); INSERT INTO msk_log_sources SELECT cluster_arn,broker,destination,file_identity,offset FROM current_sources; DROP TABLE current_sources; COMMIT;")
    emulator(executable=binary);active(api,arn)
    append(database,arn,b'after schema upgrade\n');wait_message(logs,'brokers','after schema upgrade')
    assert len([item for item in events(logs,'brokers') if item['message']=='committed before schema upgrade'])==1
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT DISTINCT kind FROM msk_log_sources").fetchall()==[('cloudWatchLogs',)]
        assert {row[1] for row in saved}=={row[0] for row in db.execute('SELECT broker FROM msk_log_sources')}
    complete(api,update(api,arn,LoggingInfo=configuration()))
    append(database,arn,b'new destinations after migration\n')
    wait_s3(s3,'broker-direct',b'new destinations after migration\n')
    assert not any(b'committed before schema upgrade' in value for value in contents(s3,'broker-direct').values())
    api.delete_cluster(ClusterArn=arn)


def test_omitted_sinks_keep_independent_pending_bytes_and_firehose_buffer(emulator):
    reduced=os.environ.get('AWS_MOCK_MSK_FIREHOSE_ONLY_BINARY')
    if not reduced:pytest.skip('Set AWS_MOCK_MSK_FIREHOSE_ONLY_BINARY to cli,msk,ec2,firehose,sts')
    binary=os.environ.get('AWS_MOCK_MSK_BINARY')
    process,endpoint,database=emulator(executable=binary);s3,firehose=setup(endpoint,logs=False)
    api,arn=create(endpoint,LoggingInfo=configuration(logs=False));endpoints,_=active(api,arn)
    append(database,arn,b'before removing S3\n')
    for bucket in ['broker-direct','broker-firehose']:wait_s3(s3,bucket,b'before removing S3\n')
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(database) as db:saved=db.execute("SELECT broker,file_identity,offset FROM msk_log_sources WHERE kind='s3' ORDER BY broker").fetchall()
    process,_,_=emulator(executable=reduced);restored,_=active(api,arn)
    assert restored['BootstrapBrokerStringTls']==endpoints['BootstrapBrokerStringTls']
    append(database,arn,b'buffered with S3 absent\n')
    def buffered():
        with sqlite3.connect(database) as db:
            return any(b'buffered with S3 absent' in row[0] for row in db.execute('SELECT data FROM firehose_records'))
    wait(buffered)
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT broker,file_identity,offset FROM msk_log_sources WHERE kind='s3' ORDER BY broker").fetchall()==saved
    error('NotImplemented',update,api=api,arn=arn,LoggingInfo=configuration(logs=False))
    process.kill();process.wait(timeout=15);emulator(executable=binary);active(api,arn)
    for bucket in ['broker-direct','broker-firehose']:
        wait_s3(s3,bucket,b'buffered with S3 absent\n');wait_s3(s3,bucket,b'before removing S3\n')
    api.delete_cluster(ClusterArn=arn)


def test_failed_final_destination_preserves_files_and_flushes_other_sinks(emulator):
    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_MSK_BINARY'))
    s3, _ = setup(endpoint)
    logs = client(endpoint, 'logs')
    api, arn = create(endpoint, LoggingInfo=configuration()); active(api, arn)
    logs.delete_log_group(logGroupName='brokers')
    marker = b'final output while CloudWatch is unavailable\n'
    append(database, arn, marker)
    error('ResourceNotFoundException', api.delete_cluster, ClusterArn=arn)
    assert api.describe_cluster(ClusterArn=arn)['ClusterInfo']['State'] == 'DELETING'
    path = files(database, arn)[0]
    assert path.exists()
    for bucket in ['broker-direct', 'broker-firehose']:
        wait_s3(s3, bucket, marker)
    logs.create_log_group(logGroupName='brokers')
    wait_message(logs, 'brokers', marker.decode().rstrip())
    wait(lambda: api.list_clusters()['ClusterInfoList'] == [])
    assert not path.exists()
    for bucket in ['broker-direct', 'broker-firehose']:
        assert sum(data.count(marker) for data in contents(s3, bucket).values()) == 1
