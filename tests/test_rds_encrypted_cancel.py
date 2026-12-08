"""libpq 17 encrypted cancellation reaches the backend that owns the session."""
import ctypes
import os
from pathlib import Path

import pytest

from test_discovered_logs import services, until
from test_rds import client
from test_rds_custom_endpoints import cluster, create
from test_rds_instances import postgres, sql
from test_rds_members import create as member
from test_rds_proxy_endpoints import proxy, endpoint

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS')!='1',reason='Requires PostgreSQL 17')


@pytest.fixture
def libpq():
    if not os.environ.get('AWS_MOCK_POSTGRES17_BIN'):pytest.skip('Set AWS_MOCK_POSTGRES17_BIN')
    binary=Path(os.environ['AWS_MOCK_POSTGRES17_BIN']).resolve()
    library=ctypes.CDLL(str(binary.parent/'lib'/'libpq.so'))
    pointer=ctypes.c_void_p
    for name,result,args in [
        ('PQconnectdb',pointer,[ctypes.c_char_p]),('PQstatus',ctypes.c_int,[pointer]),
        ('PQerrorMessage',ctypes.c_char_p,[pointer]),('PQbackendPID',ctypes.c_int,[pointer]),
        ('PQsendQuery',ctypes.c_int,[pointer,ctypes.c_char_p]),
        ('PQcancelCreate',pointer,[pointer]),('PQcancelBlocking',ctypes.c_int,[pointer]),
        ('PQcancelErrorMessage',ctypes.c_char_p,[pointer]),('PQcancelFinish',None,[pointer]),
        ('PQgetResult',pointer,[pointer]),('PQresultStatus',ctypes.c_int,[pointer]),
        ('PQresultErrorMessage',ctypes.c_char_p,[pointer]),('PQclear',None,[pointer]),
        ('PQfinish',None,[pointer]),
    ]:
        function=getattr(library,name);function.restype=result;function.argtypes=args
    return library,binary


@pytest.mark.parametrize('kind,change',[('member',None),('cluster',None),('custom',None),('custom','removed'),('custom','inactive'),('proxy',None)])
@pytest.mark.parametrize('major,negotiation',[('16','postgres'),('17','postgres'),('17','direct')])
def test_encrypted_cancel_reaches_original_reader(services,libpq,kind,change,major,negotiation,monkeypatch,request):
    pq,postgres=libpq
    if major=='16':postgres=request.getfixturevalue('postgres')
    _,url,state=services('rds','--postgres-bin',str(postgres));api=client(url)
    group=cluster(api,major=major);member(api)
    readers=[member(api,name) for name in ['reader-a','reader-b']]
    if kind=='member':host=readers[0]['Endpoint']['Address'];port=readers[0]['Endpoint']['Port']
    elif kind=='cluster':host=group['ReaderEndpoint'];port=group['Port']
    elif kind=='custom':host=create(api,'balanced',EndpointType='READER')['Endpoint'];port=group['Port']
    else:
        proxy(api);api.register_db_proxy_targets(DBProxyName='application-proxy',DBClusterIdentifiers=['application'])
        host=endpoint(api,'balanced','READ_ONLY')['Endpoint'];port=5432
    monkeypatch.setenv('PGPASSWORD',"local'pass\\word1")
    conn=pq.PQconnectdb(f"host={host} port={port} user=developer dbname=app sslmode=verify-full channel_binding=require sslnegotiation={negotiation} sslrootcert={state.with_suffix('.rds')/'ca.crt'} connect_timeout=2 options='-c statement_timeout=5000'".encode())
    try:
        assert pq.PQstatus(conn)==0,pq.PQerrorMessage(conn)
        pid=pq.PQbackendPID(conn)
        assert pq.PQsendQuery(conn,b'SELECT pg_sleep(20)')==1
        owner=until(lambda:next((reader for reader in readers if sql(postgres,reader,state,f"SELECT wait_event='PgSleep' FROM pg_stat_activity WHERE pid={pid}")=='t'),None))
        if change:
            excluded=[owner['DBInstanceIdentifier']] if change=='removed' else ['reader-a','reader-b']
            api.modify_db_cluster_endpoint(DBClusterEndpointIdentifier='balanced',ExcludedMembers=excluded)
        cancel=pq.PQcancelCreate(conn)
        try:assert pq.PQcancelBlocking(cancel)==1,pq.PQcancelErrorMessage(cancel)
        finally:pq.PQcancelFinish(cancel)
        result=pq.PQgetResult(conn)
        try:
            assert pq.PQresultStatus(result)==7
            assert b'canceling statement due to user request' in pq.PQresultErrorMessage(result)
        finally:pq.PQclear(result)
    finally:pq.PQfinish(conn)
    if kind=='proxy':api.delete_db_proxy(DBProxyName='application-proxy')
    if kind=='custom':api.delete_db_cluster_endpoint(DBClusterEndpointIdentifier='balanced')
    for name in ['reader-a','reader-b','writer']:api.delete_db_instance(DBInstanceIdentifier=name)
    api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)


def test_proxy_certificate_refresh_preserves_concurrent_tls_connections(services,libpq,monkeypatch):
    import threading
    from concurrent.futures import ThreadPoolExecutor
    pq,postgres=libpq
    _,url,state=services('rds','--postgres-bin',str(postgres));api=client(url)
    cluster(api,major='17');member(api);member(api,'reader-a');member(api,'reader-b')
    proxy(api);api.register_db_proxy_targets(DBProxyName='application-proxy',DBClusterIdentifiers=['application'])
    doc=endpoint(api,'balanced','READ_ONLY')
    monkeypatch.setenv('PGPASSWORD',"local'pass\\word1")
    conninfo=f"host={doc['Endpoint']} port=5432 user=developer dbname=app sslmode=verify-full channel_binding=require sslrootcert={state.with_suffix('.rds')/'ca.crt'} connect_timeout=2".encode()
    stopped=threading.Event();opened=threading.Event()
    def connect():
        count=0
        while not stopped.is_set():
            conn=pq.PQconnectdb(conninfo)
            try:assert pq.PQstatus(conn)==0,pq.PQerrorMessage(conn)
            finally:pq.PQfinish(conn)
            count+=1;opened.set()
        return count
    with ThreadPoolExecutor(max_workers=1) as pool:
        task=pool.submit(connect)
        try:
            assert opened.wait(timeout=5)
            for index in range(3):endpoint(api,f'additional-{index}')
        finally:stopped.set()
        assert task.result(timeout=5)>3
    api.delete_db_proxy(DBProxyName='application-proxy')
    for name in ['reader-a','reader-b','writer']:api.delete_db_instance(DBInstanceIdentifier=name)
    api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)
