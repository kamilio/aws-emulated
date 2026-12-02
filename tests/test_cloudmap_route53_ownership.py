"""Route 53 preserves managed DNS and ownership while upgrading Cloud Map state."""
import json
import os
import sqlite3
import subprocess

import pytest
import requests
from test_ecs_runtime import runtime
from test_launch_templates import error
from test_route53 import client as route53, change, record
from test_route53_dns import query, values
from test_servicediscovery import client, namespace, operation, start


def binary(variable):
    value=os.environ.get(variable)
    if not value:pytest.skip('Set '+variable)
    return value


def populated(emulator):
    process,endpoint,database,host,port=start(emulator,binary('AWS_MOCK_CLOUDMAP_LEGACY_BINARY'))
    api,r53=client(endpoint),route53(endpoint)
    ns=namespace(api,'upgrade.test','DNS_PUBLIC',Properties={'DnsProperties':{'SOA':{'TTL':73}}})
    service=api.create_service(Name='api',NamespaceId=ns['Id'],DnsConfig={'DnsRecords':[{'Type':'A','TTL':30},{'Type':'AAAA','TTL':30}]},HealthCheckCustomConfig={'FailureThreshold':1})['Service']
    for name,ipv4,ipv6 in [('one','192.0.2.1','2001:db8::1'),('two','192.0.2.2','2001:db8::2')]:
        operation(api,api.register_instance(ServiceId=service['Id'],InstanceId=name,Attributes={'AWS_INSTANCE_IPV4':ipv4,'AWS_INSTANCE_IPV6':ipv6}))
    api.update_instance_custom_health_status(ServiceId=service['Id'],InstanceId='two',Status='UNHEALTHY')
    api.tag_resource(ResourceARN=ns['Arn'],Tags=[{'Key':'upgrade','Value':'preserved'}])
    manual=record('manual.upgrade.test',values=('192.0.2.100',))
    zone=ns['Properties']['DnsProperties']['HostedZoneId']
    change(r53,zone,('CREATE',manual))
    return process,endpoint,database,ns,service,manual


@pytest.mark.parametrize('target',['AWS_MOCK_CLOUDMAP_BINARY','AWS_MOCK_ROUTE53_ONLY_BINARY'])
def test_legacy_records_migrate_with_health_ownership_and_namespace_rollback(emulator,target):
    process,endpoint,database,ns,service,manual=populated(emulator)
    api,r53=client(endpoint),route53(endpoint)
    zone=ns['Properties']['DnsProperties']['HostedZoneId']
    expected=r53.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    with sqlite3.connect(database) as db:
        previous=db.execute('SELECT * FROM discovery_dns_records ORDER BY zone,name,kind').fetchall()
        assert previous
    process.kill();process.wait(timeout=15)
    process,_,_,host,port=start(emulator,binary(target))
    assert r53.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']==expected
    assert values(query(host,port,'api.upgrade.test'))=={'192.0.2.1'}
    assert values(query(host,port,'api.upgrade.test','AAAA',tcp=True))=={'2001:db8::1'}
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='discovery_dns_records'").fetchall()
        assert db.execute('SELECT * FROM route53_service_records ORDER BY zone,name,kind').fetchall()==previous
        assert json.loads(db.execute('SELECT internal FROM route53_zones WHERE id=?',[zone]).fetchone()[0])['CloudMapNamespace']==ns['Arn']
        assert {row[2] for row in db.execute('PRAGMA foreign_key_list(route53_service_records)')}=={'route53_zones'}
        assert db.execute('PRAGMA foreign_key_check').fetchall()==[]
    error('InvalidInput',r53.delete_hosted_zone,Id=zone)
    error('InvalidChangeBatch',lambda:change(r53,zone,('UPSERT',record('api.upgrade.test'))))
    process.kill();process.wait(timeout=15)
    _,_,_,host,port=start(emulator,binary('AWS_MOCK_CLOUDMAP_BINARY'))
    assert api.list_tags_for_resource(ResourceARN=ns['Arn'])['Tags']==[{'Key':'upgrade','Value':'preserved'}]
    api.update_instance_custom_health_status(ServiceId=service['Id'],InstanceId='two',Status='HEALTHY')
    assert values(query(host,port,'api.upgrade.test'))=={'192.0.2.1','192.0.2.2'}
    operation(api,api.update_public_dns_namespace(Id=ns['Id'],Namespace={'Properties':{'DnsProperties':{'SOA':{'TTL':91}}}}))
    assert next(row for row in r53.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] if row['Type']=='SOA')['TTL']==91
    for instance in ['one','two']:operation(api,api.deregister_instance(ServiceId=service['Id'],InstanceId=instance))
    api.delete_service(Id=service['Id'])
    error('HostedZoneNotEmpty',api.delete_namespace,Id=ns['Id'])
    assert api.get_namespace(Id=ns['Id'])['Namespace']['Id']==ns['Id']
    error('InvalidInput',r53.delete_hosted_zone,Id=zone)
    change(r53,zone,('DELETE',manual))
    operation(api,api.delete_namespace(Id=ns['Id']))
    assert r53.list_hosted_zones()['HostedZones']==[]
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT * FROM route53_service_records').fetchall()==[]
        assert db.execute('PRAGMA foreign_key_check').fetchall()==[]


def test_failed_storage_migration_preserves_original_records_and_owner_metadata(emulator):
    process,endpoint,database,ns,_,_=populated(emulator)
    zone=ns['Properties']['DnsProperties']['HostedZoneId']
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(database) as db:
        previous=db.execute('SELECT * FROM discovery_dns_records').fetchall()
        metadata=db.execute('SELECT internal FROM route53_zones WHERE id=?',[zone]).fetchone()[0]
        db.execute('CREATE TABLE route53_service_records(service TEXT NOT NULL,zone TEXT NOT NULL REFERENCES route53_zones(id) ON DELETE CASCADE,name TEXT NOT NULL,kind TEXT NOT NULL,policy TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(zone,name,kind))')
        db.execute("CREATE TRIGGER fail_migration BEFORE INSERT ON route53_service_records BEGIN SELECT RAISE(ABORT,'injected migration failure'); END")
    result=subprocess.run([binary('AWS_MOCK_ROUTE53_ONLY_BINARY'),'--bind','127.0.0.1:0','--data',str(database)],text=True,capture_output=True,timeout=15)
    assert result.returncode!=0 and 'Database operation failed' in result.stderr
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT * FROM discovery_dns_records').fetchall()==previous
        assert db.execute('SELECT * FROM route53_service_records').fetchall()==[]
        assert db.execute('SELECT internal FROM route53_zones WHERE id=?',[zone]).fetchone()[0]==metadata
        db.execute('DROP TRIGGER fail_migration')
    _,_,_,host,port=start(emulator,binary('AWS_MOCK_ROUTE53_ONLY_BINARY'))
    assert values(query(host,port,'api.upgrade.test'))=={'192.0.2.1'}
    error('InvalidInput',route53(endpoint).delete_hosted_zone,Id=zone)


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS')!='1',reason='Requires Docker')
@pytest.mark.parametrize('migrated',[False,True])
def test_ecs_only_cleanup_preserves_manual_records_before_and_after_migration(emulator,request,monkeypatch,migrated):
    from test_ecs_discovery import setup, tasks, registered, cleanup
    from test_ecs_services import settled
    initial=binary('AWS_MOCK_CLOUDMAP_BINARY' if migrated else 'AWS_MOCK_CLOUDMAP_LEGACY_BINARY')
    monkeypatch.setenv('AWS_MOCK_ECS_BINARY',initial)
    process,endpoint,database,owner=request.getfixturevalue('runtime')
    process.terminate();process.wait(timeout=15)
    advertised=endpoint.replace('127.0.0.1',os.environ['AWS_MOCK_TEST_ECS_HOST'])
    process,_,_=emulator('--dns-bind','127.0.0.1:0','--endpoint',advertised,executable=initial)
    state=setup(endpoint,kind='SRV',count=1,checked=False)
    api,_,cloud,_,_,_,_,registry=state
    settled(api);task,=tasks(api)
    assert len(registered(cloud,registry))==1
    cloud.register_instance(ServiceId=registry['Id'],InstanceId='external',Attributes={'AWS_INSTANCE_IPV4':'192.0.2.78','AWS_INSTANCE_PORT':'4444'})
    process.kill();process.wait(timeout=15)
    process,_,_=emulator('--endpoint',advertised,executable=binary('AWS_MOCK_ECS_ONLY_BINARY'))
    assert requests.get(endpoint+'/health',timeout=5).json()['services']=={'ecs':'running'}
    api.delete_service(cluster='app',service='web',force=True);settled(api,inactive=True)
    with sqlite3.connect(database) as db:
        table='route53_service_records' if migrated else 'discovery_dns_records'
        groups=[json.loads(row[0]) for row in db.execute('SELECT document FROM '+table)]
        assert groups and {entry['instance'] for group in groups for entry in group}=={'external'}
        assert db.execute('SELECT count(*) FROM discovery_ecs_instances').fetchone()[0]==0
    process.terminate();process.wait(timeout=15)
    _,_,_,host,port=start(emulator,binary('AWS_MOCK_CLOUDMAP_BINARY'))
    assert values(query(host,port,'api.tasks.internal','SRV'))=={'1 1 4444 external.api.tasks.internal.'}
    assert values(query(host,port,task['taskArn'].rsplit('/',1)[1]+'.api.tasks.internal'))==set()
    cloud.deregister_instance(ServiceId=registry['Id'],InstanceId='external')
    cleanup(state,owner)

