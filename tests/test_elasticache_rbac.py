import json
import os
import signal
import sqlite3
import time

import pytest
from test_elasticache import runtime
from test_elasticache_replication import create, ready, primary
from test_elasticache_tls import TOKEN, connect, command
from test_elasticache_transport import pids
from test_ec2_acls import failure
from test_sns import client

PASSWORD = 'ApplicationPassword-123!'
NEXT = 'ReplacementPassword-456!'


def user(api, name='app', **kwargs):
    request = dict(UserId=name, UserName=name, Engine='redis',
                   AccessString='on ~app:* &app:* +@all', Passwords=[PASSWORD])
    request.update(kwargs)
    if ("AuthenticationMode" in kwargs or kwargs.get("NoPasswordRequired")) and "Passwords" not in kwargs:
        request.pop("Passwords")
    return api.create_user(**request)


def users(api):
    user(api, 'disabled', UserName='default', AccessString='off -@all')
    user(api)
    return api.create_user_group(UserGroupId='applications', Engine='redis', UserIds=['disabled', 'app'])


def active(api, id='app'):
    deadline = time.monotonic()+30
    while True:
        doc = api.describe_users(UserId=id)['Users'][0]
        if doc['Status'] == 'active': return doc
        assert time.monotonic() < deadline, doc
        time.sleep(.1)


def login(endpoint, ca, username='app', password=PASSWORD):
    connection = connect(endpoint, ca)
    assert command(connection, 'AUTH', username, password) == b'+OK'
    return connection


def test_valkey_group_without_default_denies_anonymous_and_delivers_pubsub(emulator):
    from test_elasticache_optional_auth import frame, reply
    executable = os.environ.get('AWS_MOCK_VALKEY_SERVER')
    if not executable:
        pytest.skip('Set AWS_MOCK_VALKEY_SERVER')
    process, endpoint, database = emulator('--cache-runtime', executable)
    api = client(endpoint, 'elasticache')
    user(api, Engine='valkey')
    api.create_user_group(UserGroupId='applications', Engine='valkey', UserIds=['app'])
    create(api, Engine='valkey', EngineVersion='8.1', NumCacheClusters=2,
           TransitEncryptionEnabled=True, UserGroupIds=['applications'])
    ca = database.with_suffix('.elasticache')/'tls'/'ca.crt'

    def verify():
        writer = ready(api)['NodeGroups'][0]['PrimaryEndpoint']
        with connect(writer, ca) as anonymous:
            assert command(anonymous, 'PING').startswith(b'-NOAUTH')
            assert command(anonymous, 'AUTH', 'default', PASSWORD).startswith(b'-WRONGPASS')
        with login(writer, ca) as publisher, login(writer, ca) as subscriber, subscriber.makefile('rb') as stream:
            subscriber.sendall(frame('SUBSCRIBE', 'app:events'))
            assert reply(stream) == [b'subscribe', b'app:events', b':1']
            assert command(publisher, 'PUBLISH', 'app:events', 'delivered') == b':1'
            assert reply(stream) == [b'message', b'app:events', b'delivered']
            assert command(publisher, 'PUBLISH', 'other:events', 'denied').startswith(b'-NOPERM')
        return writer

    writer = verify()
    api.modify_user_group(UserGroupId='applications', UserIdsToAdd=['default'])
    ready(api)
    with connect(writer, ca) as old:
        assert command(old, 'PING') == b'+PONG'
        api.modify_user_group(UserGroupId='applications', UserIdsToRemove=['default'])
        ready(api)
        try:
            assert command(old, 'PING') != b'+PONG'
        except (OSError, ConnectionError):
            pass
    verify()
    process.kill(); process.wait(timeout=15); emulator()
    verify()
    api.delete_replication_group(ReplicationGroupId='replicated')


def test_user_group_api_validation_hashes_tags_scope_and_restart(emulator):
    binary = os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process, endpoint, database = emulator('--redis-server', str(runtime()), executable=binary)
    api = client(endpoint, 'elasticache')
    assert api.describe_users()['Users'][0]['UserId'] == 'default'
    failure('UserAlreadyExists', user, api=api, name='default')
    failure('InvalidParameterValue', api.modify_user, UserId='default', AccessString='off')
    for access in ['on +notacommand', 'on +@notacategory', 'on (~app:* +get',
                   'on >HiddenPassword-123', 'on (nopass +get)', 'on resetpass', 'on (#'+'a'*64+')']:
        failure('InvalidParameterValue', user, api=api, AccessString=access)
    assert [u['UserId'] for u in api.describe_users()['Users']] == ['default']
    for password in ['short', 'x'*129, 'x'*16+'@', 'x'*16+'/', 'x'*16+'"', 'x'*16+',']:
        failure('InvalidParameterValue', user, api=api, Passwords=[password])
    failure('InvalidParameterValue', user, api=api, UserName='different', AuthenticationMode={'Type':'iam'})
    group = users(api)
    assert group['Status'] == 'active' and set(group['UserIds']) == {'disabled','app'}
    assert active(api)['UserGroupIds'] == ['applications']
    failure('DefaultUserRequired', api.create_user_group, UserGroupId='invalid', Engine='redis', UserIds=['app'])
    user(api, 'same-name', UserName='app')
    failure('DuplicateUserName', api.modify_user_group, UserGroupId='applications', UserIdsToAdd=['same-name'])
    failure('DefaultUserAssociatedToUserGroup', api.delete_user, UserId='disabled')
    failure('InvalidParameterValue', api.modify_user, UserId='app', AccessString='on +nonexistent')
    assert active(api)['AccessString'] == 'on ~app:* &app:* +@all'
    arn = active(api)['ARN']
    api.add_tags_to_resource(ResourceName=arn, Tags=[{'Key':'project','Value':'local'}])
    assert api.list_tags_for_resource(ResourceName=arn)['TagList'] == [{'Key':'project','Value':'local'}]
    assert client(endpoint, 'elasticache', region='eu-west-1').describe_user_groups()['UserGroups'] == []
    assert PASSWORD not in json.dumps(api.describe_users())
    with sqlite3.connect(database) as db:
        docs = [value for (value,) in db.execute("SELECT document FROM elasticache_resources WHERE kind='user'")]
        assert all(PASSWORD not in value for value in docs)
        assert len(json.loads(docs[0])['Local']['PasswordHashes'][0]) == 64
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    assert active(api)['Authentication'] == {'Type':'password','PasswordCount':1}
    api.delete_user(UserId='app')
    assert api.describe_user_groups(UserGroupId='applications')['UserGroups'][0]['UserIds'] == ['disabled']
    api.delete_user_group(UserGroupId='applications')
    api.delete_user(UserId='disabled'); api.delete_user(UserId='same-name')
    assert [u['UserId'] for u in api.describe_users()['Users']] == ['default']
    assert list(database.with_suffix('.elasticache').iterdir()) == []


def test_native_permissions_rotation_scaling_failover_and_restart(emulator):
    binary = os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process, endpoint, database = emulator('--redis-server', str(runtime()), executable=binary)
    api = client(endpoint, 'elasticache'); users(api)
    create(api, NumCacheClusters=2, TransitEncryptionEnabled=True, UserGroupIds=['applications'])
    group = ready(api)
    assert group['UserGroupIds'] == ['applications'] and not group['AuthTokenEnabled']
    assert api.describe_user_groups(UserGroupId='applications')['UserGroups'][0]['ReplicationGroups'] == ['replicated']
    ca = database.with_suffix('.elasticache')/'tls'/'ca.crt'
    writer = group['NodeGroups'][0]['PrimaryEndpoint']
    original = pids(database)
    with connect(writer, ca) as anonymous:
        assert command(anonymous, 'PING').startswith(b'-NOAUTH')
        assert command(anonymous, 'AUTH', PASSWORD).startswith(b'-WRONGPASS')
    with login(writer, ca) as connection:
        assert command(connection, 'SET', 'app:key', 'value') == b'+OK'
        assert command(connection, 'WAIT', '1', '5000') == b':1'
        assert command(connection, 'GET', 'other:key').startswith(b'-NOPERM')
        for args in [('CONFIG','GET','*'),('ACL','SETUSER','intruder','on','nopass','+@all'),('MODULE','LIST'),('REPLICAOF','NO','ONE')]:
            assert command(connection, *args).startswith(b'-NOPERM')
        api.modify_user(UserId='app', Passwords=[PASSWORD,NEXT], AccessString='on ~app:* &app:* -@all +get +ping')
        active(api)
        assert pids(database) == original
        assert command(connection, 'SET', 'app:key', 'forbidden').startswith(b'-NOPERM')
        assert command(connection, 'CLUSTER', 'SLOTS').startswith(b'-NOPERM')
        assert command(connection, 'GET', 'app:key') == b'value'
        for endpoint in [writer,group['NodeGroups'][0]['ReaderEndpoint']]:
            for password in [PASSWORD,NEXT]:
                with login(endpoint,ca,password=password) as new:
                    assert command(new,'GET','app:key') == b'value'
        api.modify_user(UserId='app', AuthenticationMode={'Type':'password','Passwords':[NEXT]}, AccessString='on ~app:* &app:* +@all')
        active(api)
        assert command(connection, 'PING') == b'+PONG'
        with connect(writer,ca) as bad:
            assert command(bad,'AUTH','app',PASSWORD).startswith(b'-WRONGPASS')
    api.increase_replica_count(ReplicationGroupId='replicated', NewReplicaCount=2, ApplyImmediately=True)
    group = ready(api)
    with login(writer,ca,password=NEXT) as connection:
        assert command(connection,'SET','app:key','scaled') == b'+OK'
        assert command(connection,'WAIT','2','5000') == b':2'
    previous=primary(group)
    api.test_failover(ReplicationGroupId='replicated',NodeGroupId='0001'); group=ready(api,previous=previous)
    process.kill();process.wait(timeout=15);emulator(executable=binary);group=ready(api)
    for member in group['NodeGroups'][0]['NodeGroupMembers']:
        with login(member['ReadEndpoint'],ca,password=NEXT) as connection:
            assert command(connection,'GET','app:key') == b'scaled'
    failure('InvalidUserGroupState',api.delete_user_group,UserGroupId='applications')
    api.delete_replication_group(ReplicationGroupId='replicated')
    api.delete_user_group(UserGroupId='applications')
    api.delete_user(UserId='app');api.delete_user(UserId='disabled')


@pytest.mark.parametrize("legacy_auth", [False, True])
def test_attach_auth_group_delete_user_and_detach(emulator, legacy_auth):
    _, endpoint, database = emulator('--redis-server', str(runtime()), executable=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY'))
    api=client(endpoint,'elasticache');users(api)
    create(api,NumCacheClusters=2,TransitEncryptionEnabled=True,**({'AuthToken':TOKEN} if legacy_auth else {}))
    group=ready(api);writer=group['NodeGroups'][0]['PrimaryEndpoint']
    ca=database.with_suffix('.elasticache')/'tls'/'ca.crt'
    with connect(writer,ca) as legacy:
        if legacy_auth: assert command(legacy,'AUTH',TOKEN) == b'+OK'
        assert command(legacy,'ACL','SETUSER','unmanaged','on','>'+TOKEN,'~*','+@all') == b'+OK'
        assert command(legacy,'ACL','SETUSER','__aws_mock_control','on','>'+TOKEN,'~*','+@all') == b'+OK'
        foreign_control=login(writer,ca,username='__aws_mock_control',password=TOKEN)
        assert command(legacy,'SET','app:key','migrated') == b'+OK'
        assert command(legacy,'WAIT','1','5000') == b':1'
        if legacy_auth:
            failure('InvalidParameterCombination',api.modify_replication_group,ReplicationGroupId='replicated',UserGroupIdsToAdd=['applications'],ApplyImmediately=True)
        api.modify_replication_group(ReplicationGroupId='replicated',UserGroupIdsToAdd=['applications'],ApplyImmediately=True,**({'AuthTokenUpdateStrategy':'DELETE'} if legacy_auth else {}))
        group=ready(api)
        assert not group['AuthTokenEnabled']
        try: assert command(foreign_control,'PING') != b'+PONG'
        except (OSError,ConnectionError):pass
        finally:foreign_control.close()
        try: assert command(legacy,'PING') != b'+PONG'
        except (OSError,ConnectionError): pass
    with connect(writer,ca) as unmanaged:
        assert command(unmanaged,'AUTH','unmanaged',TOKEN).startswith(b'-WRONGPASS')
    with login(writer,ca) as connection:
        assert command(connection,'GET','app:key') == b'migrated'
        api.delete_user(UserId='app');ready(api)
        try: assert command(connection,'GET','app:key') != b'migrated'
        except (OSError,ConnectionError):pass
    with connect(writer,ca) as bad:
        assert command(bad,'AUTH','app',PASSWORD).startswith(b'-WRONGPASS')
    api.modify_replication_group(ReplicationGroupId='replicated',RemoveUserGroups=True,ApplyImmediately=True)
    ready(api)
    with connect(writer,ca) as connection:
        assert command(connection,'GET','app:key') == b'migrated'
    api.delete_user_group(UserGroupId='applications');api.delete_user(UserId='disabled')
    api.delete_replication_group(ReplicationGroupId='replicated')


def test_selectors_membership_and_default_replacement_revoke_connections(emulator):
    _, endpoint, database = emulator('--redis-server', str(runtime()), executable=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY'))
    api=client(endpoint,'elasticache')
    user(api, AccessString='on -@all (+@all ~app:* &app:*)')
    api.create_user_group(UserGroupId='applications',Engine='redis',UserIds=['default','app'])
    create(api,NumCacheClusters=2,TransitEncryptionEnabled=True,UserGroupIds=['applications'])
    group=ready(api);writer=group['NodeGroups'][0]['PrimaryEndpoint']
    ca=database.with_suffix('.elasticache')/'tls'/'ca.crt'
    with login(writer,ca) as application, connect(writer,ca) as default:
        assert command(application,'SET','app:key','selectors') == b'+OK'
        assert command(application,'GET','outside').startswith(b'-NOPERM')
        assert command(application,'CONFIG','GET','*').startswith(b'-NOPERM')
        assert command(application,'ACL','SETUSER','intruder','on','nopass').startswith(b'-NOPERM')
        assert command(default,'GET','app:key') == b'selectors'
        assert command(default,'PUBLISH','arbitrary-channel','message') == b':0'
        user(api,'disabled',UserName='default',AccessString='off -@all',NoPasswordRequired=True)
        api.modify_user_group(UserGroupId='applications',UserIdsToRemove=['default'],UserIdsToAdd=['disabled'])
        ready(api)
        try: assert command(default,'PING') != b'+PONG'
        except (OSError,ConnectionError):pass
        assert command(application,'GET','app:key') == b'selectors'
        api.modify_user(UserId='app', AccessString='on -@all (%R~app:* +get) (%W~output:* +set)')
        active(api)
        assert command(application,'GET','app:key') == b'selectors'
        assert command(application,'SET','app:key','denied').startswith(b'-NOPERM')
        assert command(application,'SET','output:key','write-only') == b'+OK'
        assert command(application,'GET','output:key').startswith(b'-NOPERM')
        api.modify_user_group(UserGroupId='applications',UserIdsToRemove=['app'])
        ready(api)
        try: assert command(application,'GET','app:key') != b'selectors'
        except (OSError,ConnectionError):pass
    api.delete_replication_group(ReplicationGroupId='replicated')
    api.delete_user_group(UserGroupId='applications')
    api.delete_user(UserId='app');api.delete_user(UserId='disabled')


def test_permission_update_resumes_after_interrupted_replica(emulator):
    binary=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process, endpoint, database=emulator('--redis-server',str(runtime()),executable=binary)
    api=client(endpoint,'elasticache');users(api)
    create(api,NumCacheClusters=2,TransitEncryptionEnabled=True,UserGroupIds=['applications'])
    group=ready(api);writer=group['NodeGroups'][0]['PrimaryEndpoint']
    ca=database.with_suffix('.elasticache')/'tls'/'ca.crt'
    with login(writer,ca) as connection:
        assert command(connection,'SET','app:key','durable') == b'+OK'
        assert command(connection,'WAIT','1','5000') == b':1'
    pid=next(pid for name,pid in pids(database).items() if name!=primary(group))
    os.kill(pid,signal.SIGSTOP)
    try:
        result=api.modify_user(UserId='app',Passwords=[NEXT],AccessString='on ~app:* -@all +get')
        assert result['Status']=='modifying'
        with sqlite3.connect(database) as db:
            doc=json.loads(db.execute("SELECT document FROM elasticache_resources WHERE kind='user' AND name='app'").fetchone()[0])
            assert NEXT not in json.dumps(doc)
            assert doc['AccessString']=='on ~app:* -@all +get'
        process.kill();process.wait(timeout=15)
    finally:
        try:os.kill(pid,signal.SIGCONT)
        except ProcessLookupError:pass
    emulator(executable=binary);group=ready(api);active(api)
    for member in group['NodeGroups'][0]['NodeGroupMembers']:
        with login(member['ReadEndpoint'],ca,password=NEXT) as connection:
            assert command(connection,'GET','app:key') == b'durable'
            assert command(connection,'SET','app:key','denied').startswith(b'-NOPERM')
        with connect(member['ReadEndpoint'],ca) as bad:
            assert command(bad,'AUTH','app',PASSWORD).startswith(b'-WRONGPASS')
    api.delete_replication_group(ReplicationGroupId='replicated')
    api.delete_user_group(UserGroupId='applications')
    api.delete_user(UserId='app');api.delete_user(UserId='disabled')


def test_user_filters_pagination_identifiers_and_password_boundaries(emulator):
    _,endpoint,database=emulator('--redis-server',str(runtime()),executable=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY'))
    api=client(endpoint,'elasticache')
    for index in range(21):
        doc=user(api,f'Paged-{index:02}',UserName='shared-name',AccessString='off -@all',NoPasswordRequired=True)
        assert doc['UserId']==f'paged-{index:02}'
    doc=user(api,'Trailing-',AccessString='off -@all',NoPasswordRequired=True)
    assert doc['UserId']=='trailing-'
    for id in ['1bad','a--b','a'*41,'naïve']:
        failure('InvalidParameterValue',user,api=api,name=id)
    first=api.describe_users(MaxRecords=20)
    second=api.describe_users(MaxRecords=20,Marker=first['Marker'])
    assert len(first['Users'])==20 and len(second['Users'])==3 and 'Marker' not in second
    assert len({u['UserId'] for u in first['Users']+second['Users']})==23
    filters=[{'Name':'UserName','Values':['shared-name']},{'Name':'UserId','Values':['paged-01','paged-20']}]
    assert [u['UserId'] for u in api.describe_users(Filters=filters)['Users']]==['paged-01','paged-20']
    assert not api.describe_users(Filters=[{'Name':'Status','Values':['modifying']}])['Users']
    failure('InvalidParameterValue',api.describe_users,Filters=[{'Name':'unknown','Values':['x']}])
    failure('InvalidParameterValue',api.describe_users,Marker=first['Marker'],MaxRecords=20,Filters=filters)
    assert [u['UserId'] for u in client(endpoint,'elasticache',account='222222222222').describe_users()['Users']]==['default']
    for doc in first['Users']+second['Users']:
        if doc['UserId']!='default':api.delete_user(UserId=doc['UserId'])
    users(api)
    create(api,NumCacheClusters=2,TransitEncryptionEnabled=True,UserGroupIds=['applications'])
    group=ready(api);writer=group['NodeGroups'][0]['PrimaryEndpoint']
    ca=database.with_suffix('.elasticache')/'tls'/'ca.crt'
    for password in ['a'*16,'z'*128,'Readable password-123!']:
        api.modify_user(UserId='app',Passwords=[password]);active(api)
        with login(writer,ca,password=password) as connection:
            assert command(connection,'SET','app:key','boundaries')==b'+OK'
            assert command(connection,'WAIT','1','5000')==b':1'
    api.delete_replication_group(ReplicationGroupId='replicated')
    api.delete_user_group(UserGroupId='applications')
    api.delete_user(UserId='app');api.delete_user(UserId='disabled')


def test_permission_update_does_not_block_pending_native_failover(emulator):
    process,endpoint,database=emulator('--redis-server',str(runtime()),executable=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY'))
    api=client(endpoint,'elasticache');users(api)
    create(api,NumCacheClusters=2,TransitEncryptionEnabled=True,UserGroupIds=['applications'])
    group=ready(api);writer=group['NodeGroups'][0]['PrimaryEndpoint']
    ca=database.with_suffix('.elasticache')/'tls'/'ca.crt'
    with login(writer,ca) as connection:
        assert command(connection,'SET','app:key','promotion')==b'+OK'
        assert command(connection,'WAIT','1','5000')==b':1'
    previous=primary(group);selected=next(name for name in group['MemberClusters'] if name!=previous)
    # Permission and failover intent can both be durable while native nodes
    # still have the old roles. Keep Redis running to reproduce that checkpoint.
    os.kill(process.pid,signal.SIGSTOP)
    try:
        with sqlite3.connect(database) as db:
            doc=json.loads(db.execute("SELECT document FROM elasticache_resources WHERE kind='replicationgroup'").fetchone()[0])
            doc['Local'].update(Primary=selected,PreviousPrimary=previous,RbacUpdating=True)
            doc['Status']='modifying'
            db.execute("UPDATE elasticache_resources SET document=? WHERE kind='replicationgroup'",[json.dumps(doc)])
            db.execute("UPDATE elasticache_resources SET document=json_set(document,'$.AccessString','on ~app:* -@all +get') WHERE kind='user' AND name='app'")
    finally:os.kill(process.pid,signal.SIGCONT)
    group=ready(api,previous=previous)
    assert primary(group)==selected
    for member in group['NodeGroups'][0]['NodeGroupMembers']:
        with login(member['ReadEndpoint'],ca) as connection:
            assert command(connection,'GET','app:key')==b'promotion'
            assert command(connection,'SET','app:key','denied').startswith(b'-NOPERM')
    api.delete_replication_group(ReplicationGroupId='replicated')
    api.delete_user_group(UserGroupId='applications')
    api.delete_user(UserId='app');api.delete_user(UserId='disabled')


def test_deleting_user_remains_visible_until_stalled_replica_revokes_access(emulator):
    binary=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process,endpoint,database=emulator('--redis-server',str(runtime()),executable=binary)
    api=client(endpoint,'elasticache');users(api)
    create(api,NumCacheClusters=2,TransitEncryptionEnabled=True,UserGroupIds=['applications'])
    group=ready(api);writer=group['NodeGroups'][0]['PrimaryEndpoint']
    ca=database.with_suffix('.elasticache')/'tls'/'ca.crt'
    with login(writer,ca) as connection:
        assert command(connection,'SET','app:key','deletion')==b'+OK'
        assert command(connection,'WAIT','1','5000')==b':1'
    pid=next(pid for name,pid in pids(database).items() if name!=primary(group))
    os.kill(pid,signal.SIGSTOP)
    try:
        assert api.delete_user(UserId='app')['Status']=='deleting'
        assert api.describe_users(UserId='app')['Users'][0]['Status']=='deleting'
        failure('UserAlreadyExists',user,api=api)
        process.kill();process.wait(timeout=15)
    finally:
        try:os.kill(pid,signal.SIGCONT)
        except ProcessLookupError:pass
    emulator(executable=binary);group=ready(api)
    failure('UserNotFound',api.describe_users,UserId='app')
    for member in group['NodeGroups'][0]['NodeGroupMembers']:
        with connect(member['ReadEndpoint'],ca) as revoked:
            assert command(revoked,'AUTH','app',PASSWORD).startswith(b'-WRONGPASS')
    api.delete_replication_group(ReplicationGroupId='replicated')
    api.delete_user_group(UserGroupId='applications');api.delete_user(UserId='disabled')
