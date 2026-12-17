"""Persistent MySQL option groups activate a real loopback-only InnoDB memcached plugin."""
import json
import os
import socket
import sqlite3

import pytest
from test_rds import error
from test_rds_mysql import mysql,create,sql,client


def group(api,name='memcache',version='8.0'):
    return api.create_option_group(OptionGroupName=name,EngineName='mysql',MajorEngineVersion=version,OptionGroupDescription='Native option group')['OptionGroup']


def option(api,name='memcache',port=11211,immediate=True,settings=None):
    return api.modify_option_group(OptionGroupName=name,OptionsToInclude=[{'OptionName':'MEMCACHED','Port':port,'OptionSettings':settings or [{'Name':'BINDING_PROTOCOL','Value':'ascii'}]}],ApplyImmediately=immediate)['OptionGroup']


def info(api,name='application'):
    return api.describe_db_instances(DBInstanceIdentifier=name)['DBInstances'][0]


def wire(address,port,command,expected):
    with socket.create_connection((address,port),timeout=3) as connection:
        connection.sendall(command)
        data=b''
        while expected not in data:
            chunk=connection.recv(4096)
            assert chunk,data
            data+=chunk
        return data


def test_option_group_control_defaults_copy_tags_validation_and_restart(emulator):
    process,endpoint,_=emulator();api=client(endpoint)
    catalog=api.describe_option_group_options(EngineName='mysql',MajorEngineVersion='8.0')['OptionGroupOptions']
    assert [v['Name'] for v in catalog]==['MEMCACHED']
    assert api.describe_option_group_options(EngineName='mysql')['OptionGroupOptions']==catalog
    assert catalog[0]['DefaultPort']==11211 and catalog[0]['PortRequired']
    error('InvalidParameterValue',api.describe_option_groups,OptionGroupName='default:mysql-8-0',EngineName='mysql')
    error('InvalidParameterValue',api.describe_option_groups,MajorEngineVersion='8.0')
    assert not api.describe_option_group_options(EngineName='mysql',MajorEngineVersion='8.4')['OptionGroupOptions']
    created=group(api)
    api.add_tags_to_resource(ResourceName=created['OptionGroupArn'],Tags=[{'Key':'native','Value':'yes'}])
    assert api.list_tags_for_resource(ResourceName=created['OptionGroupArn'])['TagList']==[{'Key':'native','Value':'yes'}]
    option(api,port=11212)
    def invalid_boolean(params,**kwargs):params['body']['ApplyImmediately']='invalid'
    api.meta.events.register('before-call.rds.ModifyOptionGroup',invalid_boolean)
    try:error('InvalidParameterValue',api.modify_option_group,OptionGroupName='memcache',OptionsToRemove=['MEMCACHED'],ApplyImmediately=True)
    finally:api.meta.events.unregister('before-call.rds.ModifyOptionGroup',invalid_boolean)
    assert api.describe_option_groups(OptionGroupName='memcache')['OptionGroupsList'][0]['Options'][0]['Port']==11212
    copied=api.copy_option_group(SourceOptionGroupIdentifier='memcache',TargetOptionGroupIdentifier='copied',TargetOptionGroupDescription='Copied native group')['OptionGroup']
    assert copied['Options'][0]['Port']==11212 and copied['OptionGroupArn']!=created['OptionGroupArn']
    error('OptionGroupAlreadyExistsFault',api.create_option_group,OptionGroupName='memcache',EngineName='mysql',MajorEngineVersion='8.0',OptionGroupDescription='duplicate')
    error('NotImplemented',api.modify_option_group,OptionGroupName='memcache',OptionsToInclude=[{'OptionName':'UNKNOWN'}],ApplyImmediately=True)
    error('InvalidParameterValue',api.modify_option_group,OptionGroupName='memcache',OptionsToInclude=[{'OptionName':'MEMCACHED','OptionSettings':[{'Name':'BINDING_PROTOCOL','Value':'invalid'}]}])
    error('InvalidParameterValue',api.delete_option_group,OptionGroupName='default:mysql-8-0')
    process.kill();process.wait(timeout=15);emulator()
    assert api.describe_option_groups(OptionGroupName='copied')['OptionGroupsList'][0]['Options'][0]['Port']==11212
    assert len(api.describe_option_groups(EngineName='mysql',MajorEngineVersion='8.0')['OptionGroupsList'])==3
    api.modify_option_group(OptionGroupName='copied',OptionsToRemove=['MEMCACHED'])
    assert not api.describe_option_groups(OptionGroupName='copied')['OptionGroupsList'][0]['Options']
    for name in ['copied','memcache']:api.delete_option_group(OptionGroupName=name)
    error('OptionGroupNotFoundFault',api.describe_option_groups,OptionGroupName='copied')


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_MYSQL')!='1',reason='Requires MySQL 8.0 memcached plugin')
def test_native_memcached_association_settings_reboot_removal_and_pending_restart(emulator,mysql):
    args=('--mysql-server',mysql[0],'--mysql-client',mysql[1])
    process,endpoint,state=emulator(*args);api=client(endpoint)
    group(api);option(api)
    created=create(api,OptionGroupName='memcache');address=created['Endpoint']['Address']
    assert created['OptionGroupMemberships']==[{'OptionGroupName':'memcache','Status':'in-sync'}]
    assert 'HELLO' in wire(address,11211,b'get AA\r\n',b'END\r\n').decode()
    wire(address,11211,b'set saved 0 0 5\r\nvalue\r\n',b'STORED\r\n')
    # Reboot must retain the data in native InnoDB rather than an in-memory cache.
    api.reboot_db_instance(DBInstanceIdentifier='application')
    assert b'value' in wire(address,11211,b'get saved\r\n',b'END\r\n')
    snapshot=api.create_db_snapshot(DBInstanceIdentifier='application',DBSnapshotIdentifier='option-snapshot')['DBSnapshot']
    assert snapshot['OptionGroupName']=='memcache'
    restored=api.restore_db_instance_from_db_snapshot(DBInstanceIdentifier='restored',DBSnapshotIdentifier='option-snapshot',DBInstanceClass='db.t3.micro')['DBInstance']
    import time
    deadline=time.monotonic()+60
    while info(api,'restored')['DBInstanceStatus']!='available' and time.monotonic()<deadline:time.sleep(.1)
    assert info(api,'restored')['DBInstanceStatus']=='available'
    assert b'value' in wire(restored['Endpoint']['Address'],11211,b'get saved\r\n',b'END\r\n')
    api.delete_db_instance(DBInstanceIdentifier='restored',SkipFinalSnapshot=True)
    error('InvalidOptionGroupStateFault',api.delete_option_group,OptionGroupName='memcache')
    # Static changes accepted for the maintenance window apply on the next startup.
    option(api,port=11212,immediate=False)
    assert info(api)['OptionGroupMemberships'][0]['Status']=='pending-apply'
    assert b'value' in wire(address,11211,b'get saved\r\n',b'END\r\n')
    process.kill();process.wait(timeout=30);emulator(*args)
    assert info(api)['OptionGroupMemberships'][0]['Status']=='in-sync'
    assert b'value' in wire(address,11212,b'get saved\r\n',b'END\r\n')
    with pytest.raises(OSError):socket.create_connection((address,11211),timeout=1)
    api.modify_option_group(OptionGroupName='memcache',OptionsToRemove=['MEMCACHED'],ApplyImmediately=True)
    with pytest.raises(OSError):socket.create_connection((address,11212),timeout=1)
    assert info(api)['OptionGroupMemberships'][0]['Status']=='in-sync'
    api.modify_db_instance(DBInstanceIdentifier='application',OptionGroupName='default:mysql-8-0',ApplyImmediately=True)
    error('InvalidOptionGroupStateFault',api.delete_option_group,OptionGroupName='memcache')
    api.delete_db_snapshot(DBSnapshotIdentifier='option-snapshot')
    api.delete_option_group(OptionGroupName='memcache')
    api.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True)


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_MYSQL')!='1',reason='Requires MySQL 8.0')
def test_failed_attachment_keeps_running_database_and_default_membership(emulator,mysql):
    _,endpoint,state=emulator('--mysql-server',mysql[0],'--mysql-client',mysql[1]);api=client(endpoint)
    created=create(api);group(api);option(api)
    with socket.socket() as occupied:
        occupied.bind((created['Endpoint']['Address'],11211));occupied.listen()
        error('InternalError',api.modify_db_instance,DBInstanceIdentifier='application',OptionGroupName='memcache',ApplyImmediately=True)
        assert sql(mysql,state,created['Endpoint'],'SELECT 1')=='1'
        assert info(api)['DBInstanceStatus']=='available'
        assert info(api)['OptionGroupMemberships'][0]['OptionGroupName']=='default:mysql-8-0'
    with sqlite3.connect(state) as db:doc=json.loads(db.execute("SELECT document FROM rds_resources WHERE kind='db'").fetchone()[0])
    pidfile=state.with_suffix('.rds')/doc['Local']['Id']/'mysql.pid'
    original_pid=pidfile.read_text()
    api.modify_db_instance(DBInstanceIdentifier='application',OptionGroupName='memcache')
    assert info(api)['OptionGroupMemberships'][0]['Status']=='pending-apply'
    assert pidfile.read_text()==original_pid
    with pytest.raises(OSError):socket.create_connection((created['Endpoint']['Address'],11211),timeout=1)
    api.modify_db_instance(DBInstanceIdentifier='application',OptionGroupName='memcache',ApplyImmediately=True)
    active_pid=pidfile.read_text()
    api.modify_db_instance(DBInstanceIdentifier='application',OptionGroupName='memcache',ApplyImmediately=True)
    option(api)
    assert pidfile.read_text()==active_pid
    wire(created['Endpoint']['Address'],11211,b'set native 0 0 5\r\nmysql\r\n',b'STORED\r\n')
    assert sql(mysql,state,created['Endpoint'],"SELECT c2 FROM test.demo_test WHERE c1='native'")=='mysql'
    api.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True)
    api.delete_option_group(OptionGroupName='memcache')


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_MYSQL')!='1',reason='Requires MySQL 8.0')
def test_missing_native_plugin_explains_manual_dependency_without_stopping_sql(emulator,mysql,tmp_path):
    plugins=tmp_path/'plugins';plugins.mkdir()
    server=tmp_path/'mysqld'
    server.write_text('#!/usr/bin/env python3\nimport os,sys\n'+f'binary={mysql[0]!r}\n'+f'extra=[] if any(x in sys.argv for x in ["--version","--initialize-insecure"]) else [{"--plugin-dir="+str(plugins)!r}]\n'+'os.execv(binary,[binary,*sys.argv[1:],*extra])\n')
    server.chmod(0o755)
    _,endpoint,state=emulator('--mysql-server',str(server),'--mysql-client',mysql[1]);api=client(endpoint)
    created=create(api);group(api);option(api)
    from botocore.exceptions import ClientError
    with pytest.raises(ClientError,match='install the matching MySQL 8.0 plugin package manually'):
        api.modify_db_instance(DBInstanceIdentifier='application',OptionGroupName='memcache',ApplyImmediately=True)
    assert info(api)['DBInstanceStatus']=='available'
    assert info(api)['OptionGroupMemberships'][0]['OptionGroupName']=='default:mysql-8-0'
    assert sql(mysql,state,created['Endpoint'],'SELECT 1')=='1'
    api.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True)
    api.delete_option_group(OptionGroupName='memcache')
