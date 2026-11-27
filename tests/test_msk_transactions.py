import os
import time
import uuid

import pytest
from confluent_kafka import Consumer, Producer, TopicPartition, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from test_msk_lifecycle import create_cluster, wait_active
from test_msk_iam import create as create_iam, oauth_config
from test_msk_tls import active


def poll(consumer, timeout=30):
    deadline = time.monotonic()+timeout
    while time.monotonic()<deadline:
        message = consumer.poll(min(1,deadline-time.monotonic()))
        if message is not None:
            assert not message.error(), message.error()
            return message
    raise AssertionError('Kafka message did not arrive')


@pytest.mark.parametrize('iam',[False,True],ids=['plaintext','iam-tls'])
def test_transactional_output_and_consumer_offsets_commit_abort_and_survive_crash(emulator,iam):
    binary = os.environ.get('AWS_MOCK_MSK_BINARY')
    process, endpoint, database = emulator(executable=binary)
    if iam:
        api, arn = create_iam(endpoint)
        endpoints,_ = active(api,arn)
        config = oauth_config(endpoints,database)
        replicas=2
    else:
        api,arn=create_cluster(endpoint)
        config={'bootstrap.servers':wait_active(api,arn)}
        replicas=1
    admin=AdminClient(config)
    for future in admin.create_topics([NewTopic('input',1,replicas),NewTopic('output',1,replicas)],request_timeout=30).values():
        future.result(timeout=35)
    source=Producer(dict(config,**{'acks':'all'}))
    errors=[]
    for value in [b'first',b'second']:
        source.produce('input',partition=0,value=value,on_delivery=lambda error,_: errors.append(error) if error else None)
    assert source.flush(20)==0 and not errors
    group='transactional-worker'
    settings=dict(config,**{'group.id':group,'enable.auto.commit':False,'enable.auto.offset.store':False,'auto.offset.reset':'earliest','isolation.level':'read_committed'})
    consumer=Consumer(settings)
    producer=Producer(dict(config,**{'transactional.id':'processor','transaction.timeout.ms':60000,'message.timeout.ms':30000}))
    try:
        producer.init_transactions(30)
        consumer.subscribe(['input'])
        message=poll(consumer)
        assert message.value()==b'first'
        producer.begin_transaction()
        producer.produce('output',partition=0,value=b'aborted',on_delivery=lambda error,_: errors.append(error) if error else None)
        assert producer.flush(20)==0 and not errors
        producer.send_offsets_to_transaction([TopicPartition('input',0,message.offset()+1)],consumer.consumer_group_metadata(),30)
        producer.abort_transaction(30)
        assert consumer.committed([TopicPartition('input',0)],timeout=10)[0].offset<0
        consumer.seek(TopicPartition('input',0,message.offset()))
        repeated=poll(consumer)
        assert repeated.value()==b'first'
        producer.begin_transaction()
        producer.produce('output',partition=0,value=b'committed',on_delivery=lambda error,_: errors.append(error) if error else None)
        producer.send_offsets_to_transaction([TopicPartition('input',0,repeated.offset()+1)],consumer.consumer_group_metadata(),30)
        producer.commit_transaction(30)
        assert not errors
        assert consumer.committed([TopicPartition('input',0)],timeout=10)[0].offset==repeated.offset()+1
    finally:
        consumer.close()
    del producer,source,admin
    for isolation,expected in [('read_committed',[b'committed']),('read_uncommitted',[b'aborted',b'committed'])]:
        reader=Consumer(dict(config,**{'group.id':str(uuid.uuid4()),'enable.auto.commit':False,'isolation.level':isolation}))
        try:
            reader.assign([TopicPartition('output',0,0)])
            assert [poll(reader).value() for _ in expected]==expected
            assert reader.poll(1) is None
        finally: reader.close()
    process.kill();process.wait(timeout=20)
    emulator(executable=binary)
    active(api,arn)
    resumed=Consumer(settings)
    try:
        resumed.assign([TopicPartition('input',0)])
        assert poll(resumed).value()==b'second'
        assert resumed.committed([TopicPartition('input',0)],timeout=10)[0].offset==1
    finally: resumed.close()
    committed=Consumer(dict(config,**{'group.id':'after-restart','isolation.level':'read_committed'}))
    try:
        committed.assign([TopicPartition('output',0,0)])
        assert poll(committed).value()==b'committed'
        assert committed.poll(1) is None
    finally: committed.close()


def test_reusing_transactional_id_fences_old_producer_and_aborts_unfinished_transaction(emulator):
    _,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_MSK_BINARY'))
    api,arn=create_cluster(endpoint)
    config={'bootstrap.servers':wait_active(api,arn),'transactional.id':'one-writer','message.timeout.ms':10000}
    admin=AdminClient({'bootstrap.servers':config['bootstrap.servers']})
    admin.create_topics([NewTopic('fencing',1,1)])['fencing'].result(timeout=20)
    first=Producer(config);first.init_transactions(30);first.begin_transaction()
    first.produce('fencing',partition=0,value=b'unfinished')
    assert first.flush(15)==0
    replacement=Producer(config);replacement.init_transactions(30)
    with pytest.raises(KafkaException) as caught: first.commit_transaction(15)
    assert caught.value.args[0].fatal()
    replacement.begin_transaction();replacement.produce('fencing',partition=0,value=b'replacement');replacement.commit_transaction(30)
    consumer=Consumer({'bootstrap.servers':config['bootstrap.servers'],'group.id':'fencing-reader','isolation.level':'read_committed'})
    try:
        consumer.assign([TopicPartition('fencing',0,0)])
        assert poll(consumer).value()==b'replacement'
        assert consumer.poll(1) is None
    finally: consumer.close()
