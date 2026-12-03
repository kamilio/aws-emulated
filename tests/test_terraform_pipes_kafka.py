"""Independent native MSK and Pipes lifecycle with real Terraform providers."""
import json
import shutil
import sqlite3
import subprocess
from pathlib import Path

import pytest
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from test_discovered_logs import services
from test_msk_discovered_logs import arguments
from test_msk_tls import active, settings
from test_pipes import client, receive, until


@pytest.mark.parametrize('provider',['5.100.0','6.74.0'])
@pytest.mark.parametrize('authentication',['tls','scram'])
def test_independent_kafka_pipes_lifecycle(services,tmp_path,provider,authentication):
    processes={service:services(service,*(arguments() if service=='kafka' else []))[0] for service in (['ec2','kafka','pipes','sqs','sts']+(['kms','secretsmanager'] if authentication=='scram' else []))}
    api=client(services.endpoints['pipes']);sqs=client(services.endpoints['sqs'],'sqs');kafka=client(services.endpoints['kafka'],'kafka')
    terraform=str(Path('.tools/terraform').resolve());work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/pipes-kafka',work)
    main=work/'main.tf';main.write_text(main.read_text().replace('6.74.0',provider))
    variables=['-var=endpoints='+json.dumps(services.endpoints),'-var=scram='+str(authentication=='scram').lower()]
    def run(command,*args):
        result=subprocess.run([terraform,command,'-input=false','-no-color',*([] if command=='init' else variables),*args],cwd=work,text=True,capture_output=True,timeout=240)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    def output():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init');run('apply','-auto-approve')
    values=output();endpoints,_=active(kafka,values['cluster'])
    if authentication=='scram':
        from test_msk_scram import authenticated,wait_access
        config=authenticated(endpoints,tmp_path/'kafka/state.sqlite',username='one',password='one-terraform-scram-password');wait_access(config)
    else:config=settings(endpoints['BootstrapBrokerStringTls'],tmp_path/'kafka/state.msk/ca.crt')
    admin=AdminClient(dict(config,**{'socket.timeout.ms':20000}))
    admin.create_topics([NewTopic('events',num_partitions=2,replication_factor=2)],request_timeout=20,operation_timeout=15)['events'].result(25)
    def deliver(revision):
        producer=Producer(config);errors=[]
        for kind in ['drop','keep']:producer.produce('events',partition=0,value=json.dumps({'kind':kind,'message':'real Kafka'}).encode(),on_delivery=lambda error,_:errors.append(error) if error else None)
        assert producer.flush(15)==0 and not errors
        assert [json.loads(m['Body']) for m in receive(sqs,values['target'])]==[{'revision':revision,'value':'real Kafka'}]
    deliver('one');assert 'No changes' in run('plan','-detailed-exitcode')
    for name,identifier in [('aws_pipes_pipe.events',values['pipe']),('aws_msk_cluster.app',values['cluster'])]+[(f'aws_secretsmanager_secret.scram["{name}"]',arn) for name,arn in values.get('secrets',{}).items()]:
        subprocess.run([terraform,'state','rm',name],cwd=work,capture_output=True,check=True)
        run('import',name,identifier)
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=revision=two'];run('apply','-auto-approve')
    if authentication=='scram':
        config=authenticated(endpoints,tmp_path/'kafka/state.sqlite',username='two',password='two-terraform-scram-password');wait_access(config)
        assert api.describe_pipe(Name=values['pipe'])['SourceParameters']['ManagedStreamingKafkaParameters']['Credentials']=={'SaslScram512Auth':values['secrets']['two']}
    deliver('two')
    for service,process in processes.items():
        process.kill();process.wait(timeout=10);services(service,*(arguments() if service=='kafka' else []))
    active(kafka,values['cluster'])
    assert 'No changes' in run('plan','-detailed-exitcode');deliver('two')
    if authentication=='scram':
        for service in ['pipes','kafka']:
            for filename in ['state.sqlite','state.sqlite-wal','server.log']:
                path=tmp_path/service/filename
                if path.exists():
                    assert b'one-terraform-scram-password' not in path.read_bytes()
                    assert b'two-terraform-scram-password' not in path.read_bytes()
    run('destroy','-auto-approve')
    assert api.list_pipes()['Pipes']==[] and kafka.list_clusters_v2()['ClusterInfoList']==[]
    def cleaned():
        with sqlite3.connect(tmp_path/'pipes/state.sqlite') as db:return not db.execute('SELECT 1 FROM pipe_batches').fetchone()
    until(cleaned)
    with sqlite3.connect(tmp_path/'kafka/state.sqlite') as db:assert db.execute('SELECT document FROM msk_pipe_sources').fetchall()==[(None,)]
