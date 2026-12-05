"""Real k3s service-account tokens exchanged through separate IAM and STS."""
import json
import sqlite3

from test_eks import runtime, network, wait, kubernetes, client, start
from test_eks_oidc import create_account, token
from test_discovered_logs import services
from test_discovered_credentials import api, error
from test_sts_discovered_keys import configure
from test_sts_web_identity import assume, rejected
from test_service_discovery import publish
from test_cognito_auth import decode


def test_real_independent_eks_signing_keys_restart_outage_and_deletion(runtime, services, emulator, tmp_path):
    process, endpoint, eksdb, _ = runtime
    eks = client(endpoint)
    eks.create_cluster(**network(endpoint))
    active = wait(eks, 'ACTIVE', timeout=600)
    services.endpoints['eks'] = endpoint
    publish(tmp_path, services.endpoints)
    admin, server = kubernetes(endpoint, tmp_path)
    create_account(admin, server, 'app')
    jwt = token(admin, server)
    claims = json.loads(decode(jwt.split('.')[1]))
    assert claims['iss'] == active['identity']['oidc']['issuer']
    iam, _, role, sts_process, sts_endpoint, db = configure(services, claims, 'sts.amazonaws.com')
    iam.put_role_policy(RoleName=role['RoleName'],PolicyName='queue-test',PolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Action':['sqs:CreateQueue','sqs:GetQueueAttributes','sqs:SendMessage','sqs:ReceiveMessage'],'Resource':'arn:aws:sqs:us-east-1:111222333444:pod-token'}]}))
    result = assume(sts_endpoint, role, jwt)
    assert result['SubjectFromWebIdentityToken'] == 'system:serviceaccount:default:app'
    credentials = result['Credentials']
    _, queue_endpoint, _ = services('sqs')
    sqs = api('sqs', queue_endpoint, credentials)
    queue = sqs.create_queue(QueueName='pod-token')['QueueUrl']
    sqs.send_message(QueueUrl=queue, MessageBody='real k3s token')
    assert sqs.receive_message(QueueUrl=queue)['Messages'][0]['Body'] == 'real k3s token'
    with sqlite3.connect(db) as sql:
        assert sql.execute('SELECT issuer,service FROM sts_issuer_sources').fetchall() == [(claims['iss'], 'eks')]
        assert not sql.execute("SELECT name FROM sqlite_master WHERE name IN ('eks_clusters','iam_resources','iam_oidc_providers')").fetchall()
    # Metadata state controls acceptance, not a direct fetch from the still-running API.
    with sqlite3.connect(eksdb) as sql:
        sql.execute("UPDATE eks_clusters SET document=json_set(document,'$.status','UPDATING')")
    rejected(sts_endpoint, role, jwt)
    with sqlite3.connect(eksdb) as sql:
        sql.execute("UPDATE eks_clusters SET document=json_set(document,'$.status','ACTIVE')")
    process.kill(); process.wait(timeout=15)
    rejected(sts_endpoint, role, jwt, code='InternalError')
    assert api('sts', sts_endpoint, credentials).get_caller_identity()['Account'] == '111222333444'
    process, _, _ = start(emulator)
    wait(eks, 'ACTIVE', timeout=180)
    assert assume(sts_endpoint, role, jwt)['Credentials']
    sts_process.kill(); sts_process.wait(timeout=10); services('sts')
    assert assume(sts_endpoint, role, jwt)['Credentials']
    with sqlite3.connect(eksdb) as sql:
        internal = json.loads(sql.execute('SELECT internal FROM eks_clusters').fetchone()[0])
    for path in [db,db.with_name(db.name+'-wal'),db.parent/'server.log']:
        if path.exists():
            contents=path.read_bytes()
            assert jwt.encode() not in contents
            assert internal['authSecret'].encode() not in contents
            assert internal['kubeconfig']['users'][0]['user']['client-key-data'].encode() not in contents
    eks.delete_cluster(name='app'); wait(eks,'DELETED')
    rejected(sts_endpoint, role, jwt)
