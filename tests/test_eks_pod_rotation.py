import json

from test_eks import client, runtime, network, wait, kubernetes, start
from test_eks_oidc import create_account, setup_role
from test_eks_nodegroups import eventually
from test_eks_pod_identity import annotate, workload, create, logs


def test_projected_token_rotates_under_real_sdk_requests(runtime,emulator,tmp_path):
    process,endpoint,_,_=runtime
    api=client(endpoint);api.create_cluster(**network(endpoint));active=wait(api,'ACTIVE')
    admin,server=kubernetes(endpoint,tmp_path);create_account(admin,server,'app')
    _,_,role=setup_role(endpoint,active['identity']['oidc']['issuer'])
    annotate(admin,server,role,**{'eks.amazonaws.com/token-expiration':'600'})
    code="""import base64,boto3,hashlib,json,os,time
from pathlib import Path
for _ in range(80):
    token=Path(os.environ['AWS_WEB_IDENTITY_TOKEN_FILE']).read_text()
    claims=json.loads(base64.urlsafe_b64decode(token.split('.')[1]+'=='))
    session=boto3.Session()
    identity=session.client('sts').get_caller_identity()
    print(json.dumps({'fingerprint':hashlib.sha256(token.encode()).hexdigest(),'issued':claims['iat'],'expires':claims['exp'],'pod':claims['kubernetes.io']['pod']['uid'],'arn':identity['Arn'],'method':session.get_credentials().method}),flush=True)
    time.sleep(10)
"""
    pod=create(admin,server,workload('rotating-identity',code));uid=pod['metadata']['uid']
    def sample():
        response=admin.get(server+'/api/v1/namespaces/default/pods/rotating-identity',timeout=15);response.raise_for_status()
        phase=response.json()['status']['phase']
        assert phase!='Failed',logs(admin,server,'rotating-identity')
        if phase!='Running':return None
        entries=[json.loads(line) for line in logs(admin,server,'rotating-identity').splitlines() if line.strip()]
        if entries:
            latest=entries[-1]
            assert latest['method']=='assume-role-with-web-identity'
            assert latest['arn'].startswith('arn:aws:sts::000000000000:assumed-role/pod-role/')
            assert latest['pod']==uid and latest['expires']-latest['issued']==600
            return latest
    first=eventually(sample,timeout=300)
    process.kill();process.wait(timeout=15);start(emulator)
    def rotated():
        value=sample()
        return value if value and value['fingerprint']!=first['fingerprint'] else None
    second=eventually(rotated,timeout=660)
    assert second['issued']>first['issued'] and second['expires']>first['expires']
    assert admin.get(server+'/api/v1/namespaces/default/pods/rotating-identity',timeout=15).json()['metadata']['uid']==uid
    api.delete_cluster(name='app');wait(api,'DELETED')
