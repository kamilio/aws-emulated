"""Public-key lifecycle and actual CloudFront private-content requests."""
import base64
import concurrent.futures
import copy
import http.client
import json
import sqlite3
import time
from urllib.parse import urlencode, urlsplit

import pytest
from botocore.exceptions import ClientError
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec, padding, rsa

from test_cloudfront import client, config, failure, origin


def private_key(kind='rsa'):
    return rsa.generate_private_key(public_exponent=65537, key_size=2048) if kind == 'rsa' else ec.generate_private_key(ec.SECP256R1())


def public_pem(key):
    return key.public_key().public_bytes(serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo).decode()


def public(api, key, reference='key', name=None):
    return api.create_public_key(PublicKeyConfig={'CallerReference': reference, 'Name': name or reference, 'EncodedKey': public_pem(key), 'Comment': 'local'})


def group(api, key, name='application'):
    return api.create_key_group(KeyGroupConfig={'Name': name, 'Items': [key], 'Comment': 'local'})


def signed(private, key_id, resource, algorithm='SHA1', policy=None, expires=None):
    expires = int(time.time()) + 600 if expires is None else expires
    document = policy if policy is not None else {'Statement': [{'Resource': resource, 'Condition': {'DateLessThan': {'AWS:EpochTime': expires}}}]}
    payload = json.dumps(document, separators=(',', ':')).encode()
    digest = hashes.SHA1() if algorithm == 'SHA1' else hashes.SHA256()
    signature = private.sign(payload, padding.PKCS1v15(), digest) if isinstance(private, rsa.RSAPrivateKey) else private.sign(payload, ec.ECDSA(digest))
    def encode(value): return base64.b64encode(value).decode().translate(str.maketrans('+=/', '-_~'))
    values = {'Key-Pair-Id': key_id, 'Signature': encode(signature), 'Hash-Algorithm': algorithm}
    values.update({'Policy': encode(payload)} if policy is not None else {'Expires': str(expires)})
    return values


def fetch(endpoint, distribution, path, values=None, cookies=None, host=None, headers=None, method='GET'):
    parsed = urlsplit(endpoint)
    connection = http.client.HTTPConnection(parsed.hostname, parsed.port, timeout=10)
    target = ('' if host else '/_cloudfront/' + distribution) + path
    if values: target += ('&' if '?' in target else '?') + urlencode(values)
    fields = dict(headers or {})
    if host: fields['Host'] = host
    if cookies: fields['Cookie'] = '; '.join('CloudFront-' + k + '=' + v for k, v in cookies.items()) + '; application=keep'
    connection.request(method, target, headers=fields)
    response = connection.getresponse(); body = response.read(); status = response.status
    connection.close()
    return status, body


def provision(api, port, private):
    key = public(api, private)['PublicKey']['Id']
    owner = group(api, key)['KeyGroup']['Id']
    cfg = config(port=port)
    cfg['DefaultCacheBehavior']['TrustedKeyGroups'] = {'Enabled': True, 'Quantity': 1, 'Items': [owner]}
    cfg['Aliases'] = {'Quantity': 1, 'Items': ['media.example.test']}
    return key, owner, api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']


def test_key_lifecycle_scopes_references_and_restart(emulator):
    process, endpoint, database = emulator(); api = client(endpoint); private = private_key()
    created = public(api, private); key = created['PublicKey']['Id']; key_config = created['PublicKey']['PublicKeyConfig']
    assert created['ResponseMetadata']['HTTPStatusCode'] == 201
    assert api.get_public_key_config(Id=key)['PublicKeyConfig'] == key_config
    failure('PublicKeyAlreadyExists', public, api=api, key=private)
    # Floci uses CallerReference for uniqueness; a duplicate display name is allowed.
    second = public(api, private_key('ec'), 'second', name='key')['PublicKey']['Id']
    assert client(endpoint, region='eu-west-1').get_public_key(Id=key)['PublicKey'] == created['PublicKey']
    failure('NoSuchPublicKey', client(endpoint, key='222222222222').get_public_key, Id=key)
    china = client(endpoint, region='cn-north-1')
    china.meta.events.register('before-sign.cloudfront', lambda request, **kw: request.context.update(signing={'region': 'cn-north-1'}))
    failure('NoSuchPublicKey', china.get_public_key, Id=key)
    failure('InvalidIfMatchVersion', api.delete_public_key, Id=key)
    assert failure('PreconditionFailed', api.delete_public_key, Id=key, IfMatch='old')['ResponseMetadata']['HTTPStatusCode'] == 412
    for field in ['Name', 'CallerReference', 'EncodedKey']:
        changed = {**key_config, field: public_pem(private_key()) if field == 'EncodedKey' else 'changed'}
        failure('CannotChangeImmutablePublicKeyFields', api.update_public_key, Id=key, IfMatch=created['ETag'], PublicKeyConfig=changed)
    updated = api.update_public_key(Id=key, IfMatch=created['ETag'], PublicKeyConfig={**key_config, 'Comment': 'updated'})
    assert updated['PublicKey']['CreatedTime'] == created['PublicKey']['CreatedTime'] and updated['ETag'] != created['ETag']
    groups = [group(api, key, name)['KeyGroup']['Id'] for name in ['one', 'two', 'three']]
    failure('KeyGroupAlreadyExists', group, api=api, key=key, name='one')
    failure('PublicKeyInUse', api.delete_public_key, Id=key, IfMatch=updated['ETag'])
    for operation, root, expected in [(api.list_public_keys, 'PublicKeyList', sorted([key, second])), (api.list_key_groups, 'KeyGroupList', sorted(groups))]:
        rows = []; marker = ''
        while True:
            page = operation(MaxItems='1', Marker=marker)[root]
            rows += [r.get('KeyGroup', r)['Id'] for r in page['Items']]
            marker = page.get('NextMarker')
            if not marker: break
        assert rows == expected
    cfg = config(); cfg['DefaultCacheBehavior']['TrustedKeyGroups'] = {'Enabled': True, 'Quantity': 1, 'Items': [groups[0]]}
    distribution = api.create_distribution(DistributionConfig=cfg); identifier = distribution['Distribution']['Id']
    assert distribution['Distribution']['ActiveTrustedKeyGroups']['Items'] == [{'KeyGroupId': groups[0], 'KeyPairIds': {'Quantity': 1, 'Items': [key]}}]
    current = api.get_key_group(Id=groups[0]); changed = current['KeyGroup']['KeyGroupConfig']; changed['Items'] = [second]
    api.update_key_group(Id=groups[0], IfMatch=current['ETag'], KeyGroupConfig=changed)
    # Distribution reads reflect live group membership without changing distribution ETag.
    read = api.get_distribution(Id=identifier)
    assert read['ETag'] == distribution['ETag'] and read['Distribution']['ActiveTrustedKeyGroups']['Items'][0]['KeyPairIds']['Items'] == [second]
    version = api.get_key_group(Id=groups[0])['ETag']
    failure('ResourceInUse', api.delete_key_group, Id=groups[0], IfMatch=version)
    process.kill(); process.wait(timeout=10); emulator()
    assert api.get_distribution(Id=identifier)['Distribution'] == read['Distribution']
    # Even disabled associations protect their group until detached.
    cfg['DefaultCacheBehavior']['TrustedKeyGroups']['Enabled'] = False
    result = api.update_distribution(Id=identifier, IfMatch=read['ETag'], DistributionConfig=cfg)
    failure('ResourceInUse', api.delete_key_group, Id=groups[0], IfMatch=version)
    cfg['DefaultCacheBehavior']['TrustedKeyGroups'] = {'Enabled': False, 'Quantity': 0}
    api.update_distribution(Id=identifier, IfMatch=result['ETag'], DistributionConfig=cfg)
    for identifier in groups:
        api.delete_key_group(Id=identifier, IfMatch=api.get_key_group(Id=identifier)['ETag'])
    api.delete_public_key(Id=key, IfMatch=updated['ETag'])
    api.delete_public_key(Id=second, IfMatch=api.get_public_key(Id=second)['ETag'])
    assert api.list_public_keys()['PublicKeyList']['Quantity'] == api.list_key_groups()['KeyGroupList']['Quantity'] == 0


def test_invalid_keys_groups_distributions_and_failed_writes(emulator):
    _, endpoint, database = emulator(); api = client(endpoint)
    for bad in [rsa.generate_private_key(public_exponent=65537, key_size=1024), ec.generate_private_key(ec.SECP384R1())]:
        failure('InvalidArgument', public, api=api, key=bad)
    failure('InvalidArgument', api.create_public_key, PublicKeyConfig={'CallerReference': 'bad', 'Name': 'bad', 'EncodedKey': 'not a key'})
    key = public(api, private_key())['PublicKey']['Id']
    for keys, code in [([], 'InvalidArgument'), ([key, key], 'InvalidArgument'), (['missing'], 'InvalidArgument'), ([key]*6, 'TooManyPublicKeysInKeyGroup')]:
        failure(code, api.create_key_group, KeyGroupConfig={'Name': 'bad', 'Items': keys})
    created = group(api, key); identifier = created['KeyGroup']['Id']
    failure('InvalidArgument', api.update_key_group, Id=identifier, IfMatch=created['ETag'], KeyGroupConfig={'Name': 'bad', 'Items': [key], 'Comment': 'x'*129})
    for trusted, code in [({'Enabled': True, 'Quantity': 0}, 'InvalidArgument'), ({'Enabled': False, 'Quantity': 1, 'Items': ['missing']}, 'TrustedKeyGroupDoesNotExist')]:
        cfg = config(); cfg['DefaultCacheBehavior']['TrustedKeyGroups'] = trusted
        failure(code, api.create_distribution, DistributionConfig=cfg)
    def update(name):
        try: return api.update_key_group(Id=identifier, IfMatch=created['ETag'], KeyGroupConfig={'Name': name, 'Items': [key]})['ETag']
        except ClientError as e:
            assert e.response['Error']['Code'] == 'PreconditionFailed'; return None
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        assert sum(v is not None for v in pool.map(update, ['first', 'second'])) == 1
    current = api.get_key_group(Id=identifier)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER key_fail BEFORE UPDATE ON cloudfront_policies BEGIN SELECT RAISE(ABORT,'injected'); END")
    with pytest.raises(ClientError): api.update_key_group(Id=identifier, IfMatch=current['ETag'], KeyGroupConfig={'Name': 'rollback', 'Items': [key]})
    assert api.get_key_group(Id=identifier)['KeyGroup'] == current['KeyGroup']
    assert api.get_key_group(Id=identifier)['ETag'] == current['ETag']


@pytest.mark.parametrize('kind', ['rsa', 'ec'])
@pytest.mark.parametrize('algorithm', ['SHA1', 'SHA256'])
@pytest.mark.parametrize('cookie', [False, True])
def test_actual_signed_requests_rotation_and_restart(emulator, origin, kind, algorithm, cookie):
    process, endpoint, _ = emulator(); api = client(endpoint); private = private_key(kind)
    port, seen = origin; key, owner, dist = provision(api, port, private)
    path = '/private/a%2Fb?value=a%20b&plus=a+b&flag&&last='
    resource = endpoint + path
    values = signed(private, key, resource, algorithm)
    def request(values=values, **kw):
        return fetch(endpoint, dist, path, cookies=values if cookie else None, values=None if cookie else values, **kw)
    assert request()[0] == 200
    assert seen[-1][1] == path
    assert {k.lower(): v for k, v in seen[-1][2].items()}.get('cookie') == ('application=keep' if cookie else None)
    assert request(method='HEAD')[0] == 200
    before = len(seen)
    assert fetch(endpoint, dist, path)[0] == 403
    assert request({**values, 'Signature': 'invalid'})[0] == 403
    assert request({**values, 'Hash-Algorithm': 'MD5'})[0] == 403
    assert request({**values, 'Expires': '0' + values['Expires']})[0] == 403
    assert request({**values, 'Key-Pair-Id': 'unknown'})[0] == 403
    assert len(seen) == before
    process.kill(); process.wait(timeout=10); emulator()
    assert request()[0] == 200
    # A live group edit revokes old signatures immediately; no distribution update is required.
    replacement = public(api, private_key(), 'replacement')['PublicKey']['Id']
    current = api.get_key_group(Id=owner)
    api.update_key_group(Id=owner, IfMatch=current['ETag'], KeyGroupConfig={'Name': 'application', 'Items': [replacement]})
    assert request()[0] == 403


def test_custom_policy_conditions_precedence_and_raw_host(emulator, origin):
    _, endpoint, _ = emulator(); api = client(endpoint); private = private_key()
    port, seen = origin; key, owner, dist = provision(api, port, private)
    resource = 'http://media.example.test/private/file?license=yes'
    policy = {'Statement': [{'Resource': 'http://media.example.test/private/*', 'Condition': {'DateLessThan': {'AWS:EpochTime': int(time.time())+600}, 'DateGreaterThan': {'AWS:EpochTime': int(time.time())-60}, 'IpAddress': {'AWS:SourceIp': '127.0.0.0/8'}}}]}
    def request(document, cookie=False, values=None, headers=None):
        signature = signed(private, key, resource, policy=document)
        return fetch(endpoint, dist, '/private/file?license=yes', host='media.example.test', cookies=signature if cookie else None, values=values if cookie else signature, headers=headers)
    assert request(policy)[0] == request(policy, cookie=True)[0] == 200
    assert seen[-1][1] == '/private/file?license=yes'
    for condition in [{'DateLessThan': {'AWS:EpochTime': int(time.time())-1}}, {'DateGreaterThan': {'AWS:EpochTime': int(time.time())+60}}, {'DateLessThan': {'AWS:EpochTime': '9999999999'}}, {'IpAddress': {'AWS:SourceIp': '192.0.2.0/24'}}, {'IpAddress': {'AWS:SourceIp': '127.0.0.1'}}, {'IpAddress': {'AWS:SourceIp': '::/0'}}]:
        changed = copy.deepcopy(policy); changed['Statement'][0]['Condition'].update(condition)
        before = len(seen)
        assert request(changed, headers={'X-Forwarded-For': '192.0.2.1', 'X-Real-IP': '192.0.2.1'})[0] == 403
        assert len(seen) == before
    for name in ['Expires', 'Policy', 'Signature', 'Key-Pair-Id', 'Hash-Algorithm']:
        assert request(policy, cookie=True, values={name: 'invalid'})[0] == 403
    changed = copy.deepcopy(policy); changed['Statement'][0].pop('Resource')
    assert request(changed)[0] == request(changed, cookie=True)[0] == 200
    changed['Statement'] *= 2
    assert request(changed)[0] == 403
    for pattern, allowed in [('http://media.example.test/private/*', True), ('*', True), ('*://media.example.test/private/*', True), ('h*://media.example.test/*', False), ('http://media.example.test*/other', False), ('http://media.example.test*', True), ('http://media.example.test/private/file?license=y?s', True), ('http://media.example.test/private/file*yes', False)]:
        changed = copy.deepcopy(policy); changed['Statement'][0]['Resource'] = pattern
        assert request(changed)[0] == (200 if allowed else 403), pattern
        if pattern.startswith('*'): assert request(changed, cookie=True)[0] == 403
    values = signed(private, key, resource)
    assert fetch(endpoint, dist, '/private/file?license=no', values=values, host='media.example.test')[0] == 403
    assert fetch(endpoint, dist, '/private/file?license=yes', values={**values, 'Policy': 'bad'}, host='media.example.test')[0] == 403
    assert fetch(endpoint, dist, '/private/file?license=yes', values=signed(private,key,resource,expires=int(time.time())-1), host='media.example.test')[0] == 403
    assert fetch(endpoint, dist, '/private/file?license=yes', values={**values, 'Policy': '$', 'Expires': None}, host='media.example.test')[0] == 403
    duplicate = '/private/file?license=yes&' + urlencode(values) + '&Signature=extra'
    assert fetch(endpoint, dist, duplicate, host='media.example.test')[0] == 403
    # An explicitly public behavior stays public while the default is protected.
    current = api.get_distribution_config(Id=dist); cfg = current['DistributionConfig']
    public_behavior = copy.deepcopy(cfg['DefaultCacheBehavior']); public_behavior.update(PathPattern='/public/*', TrustedKeyGroups={'Enabled': False, 'Quantity': 0})
    cfg['CacheBehaviors'] = {'Quantity': 1, 'Items': [public_behavior]}
    api.update_distribution(Id=dist, IfMatch=current['ETag'], DistributionConfig=cfg)
    assert fetch(endpoint,dist,'/public/file')[0] == 200
    assert fetch(endpoint,dist,'/private/file')[0] == 403


def test_botocore_signer_https_and_signed_websocket(emulator, origin):
    from datetime import datetime, timedelta, timezone
    from botocore.signers import CloudFrontSigner
    from test_cloudfront_https import details, connect, send
    from test_elbv2_websocket import backend, ws
    from websockets.exceptions import InvalidStatus
    _, endpoint, _ = emulator(); api = client(endpoint); private = private_key()
    port, seen = origin; key, owner, dist = provision(api, port, private)
    host = api.get_distribution(Id=dist)['Distribution']['DomainName']
    signer = CloudFrontSigner(key, lambda message: private.sign(message, padding.PKCS1v15(), hashes.SHA1()))
    url = signer.generate_presigned_url('https://' + host + '/private/sdk?flag', date_less_than=datetime.now(timezone.utc)+timedelta(minutes=10))
    parsed = urlsplit(url); path = parsed.path + '?' + parsed.query
    tls_port, ca = details(endpoint)
    with connect(tls_port,host,ca) as socket:
        assert send(socket,host,path)[0] == 200
    assert seen[-1][1] == '/private/sdk?flag'
    # The same HTTPS signature is invalid on HTTP, even with a spoofed forwarding header.
    assert fetch(endpoint,dist,path,host=host,headers={'X-Forwarded-Proto': 'https'})[0] == 403
    with backend('signed') as (port, _):
        current = api.get_distribution_config(Id=dist); cfg = current['DistributionConfig']
        cfg['Origins']['Items'][0]['CustomOriginConfig']['HTTPPort'] = port
        cfg['DefaultCacheBehavior']['ForwardedValues']['Headers'] = {'Quantity': 1, 'Items': ['*']}
        api.update_distribution(Id=dist,IfMatch=current['ETag'],DistributionConfig=cfg)
        base = endpoint + '/_cloudfront/' + dist
        path = '/socket?application=keep'
        values = signed(private,key,endpoint+path)
        with ws(base,path+'&'+urlencode(values)) as connection:
            initial = json.loads(connection.recv(timeout=5))
            assert initial['path'] == path
            connection.send('private frames'); assert connection.recv(timeout=5) == 'private frames'
        with pytest.raises(InvalidStatus) as denied: ws(base,path)
        assert denied.value.response.status_code == 403


def test_legacy_dangling_group_remains_readable_and_repairable(emulator, origin):
    _, endpoint, database = emulator(); api = client(endpoint)
    port, seen = origin
    created = api.create_distribution(DistributionConfig=config(port=port)); dist = created['Distribution']['Id']
    with sqlite3.connect(database) as db:
        raw = json.loads(db.execute('SELECT document FROM cloudfront_distributions WHERE id=?', (dist,)).fetchone()[0])
        raw['DistributionConfig']['DefaultCacheBehavior']['TrustedKeyGroups'] = {'Enabled': True, 'Quantity': 1, 'Items': ['legacy-missing']}
        db.execute('UPDATE cloudfront_distributions SET document=? WHERE id=?', (json.dumps(raw), dist))
    current = api.get_distribution_config(Id=dist)
    assert current['DistributionConfig']['DefaultCacheBehavior']['TrustedKeyGroups']['Items'] == ['legacy-missing']
    assert fetch(endpoint,dist,'/private')[0] == 403 and not seen
    current['DistributionConfig']['DefaultCacheBehavior']['TrustedKeyGroups'] = {'Enabled': False, 'Quantity': 0}
    api.update_distribution(Id=dist,IfMatch=current['ETag'],DistributionConfig=current['DistributionConfig'])
    assert fetch(endpoint,dist,'/private')[0] == 200


def test_encoded_paths_cannot_bypass_private_behavior(emulator, origin):
    _, endpoint, _ = emulator(); api = client(endpoint); private = private_key()
    port, seen = origin; key, owner, dist = provision(api, port, private)
    current = api.get_distribution_config(Id=dist); cfg = current['DistributionConfig']
    protected = copy.deepcopy(cfg['DefaultCacheBehavior']); protected['PathPattern'] = '/private/*'
    cfg['DefaultCacheBehavior']['TrustedKeyGroups'] = {'Enabled': False, 'Quantity': 0}
    cfg['CacheBehaviors'] = {'Quantity': 1, 'Items': [protected]}
    api.update_distribution(Id=dist,IfMatch=current['ETag'],DistributionConfig=cfg)
    for path in ['/private/asset', '/private%2Fasset', '/%70rivate/asset', '/public/../private/asset', '/public/%2e%2e/private/asset']:
        before = len(seen)
        assert fetch(endpoint,dist,path)[0] == 403, path
        assert len(seen) == before
        values = signed(private,key,endpoint+path)
        assert fetch(endpoint,dist,path,values=values)[0] == 200
        assert seen[-1][1] == path
    assert fetch(endpoint,dist,'/public/asset')[0] == 200


def test_aws_cli_public_key_and_group_lifecycle(emulator, tmp_path):
    from test_logs_cli import cli
    _, endpoint, _ = emulator()
    key_config = tmp_path / 'public-key.json'
    key_config.write_text(json.dumps({'CallerReference': 'cli', 'Name': 'cli', 'EncodedKey': public_pem(private_key()), 'Comment': 'cli'}))
    key = json.loads(cli(endpoint,'cloudfront','create-public-key','--public-key-config','file://' + str(key_config)))
    identifier = key['PublicKey']['Id']
    group_config = tmp_path / 'key-group.json'; group_config.write_text(json.dumps({'Name': 'cli', 'Items': [identifier], 'Comment': 'cli'}))
    created = json.loads(cli(endpoint,'cloudfront','create-key-group','--key-group-config','file://' + str(group_config)))
    group_id = created['KeyGroup']['Id']
    assert json.loads(cli(endpoint,'cloudfront','get-key-group-config','--id',group_id))['KeyGroupConfig']['Items'] == [identifier]
    assert json.loads(cli(endpoint,'cloudfront','list-public-keys'))['PublicKeyList']['Items'][0]['Id'] == identifier
    cli(endpoint,'cloudfront','delete-key-group','--id',group_id,'--if-match',created['ETag'])
    cli(endpoint,'cloudfront','delete-public-key','--id',identifier,'--if-match',key['ETag'])
