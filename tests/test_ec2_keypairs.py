import base64
import hashlib
import hmac
import shutil
import subprocess
from pathlib import Path
import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec, ed25519, rsa


@pytest.fixture
def keys():
    return {'rsa': rsa.generate_private_key(public_exponent=65537, key_size=2048), 'ed25519': ed25519.Ed25519PrivateKey.generate()}


@pytest.fixture
def api(emulator):
    binary = os.environ.get('AWS_MOCK_EC2_BINARY')
    process, endpoint, database = emulator(executable=binary)
    def client(account='123456789012', region='us-east-1'):
        return boto3.client('ec2', endpoint_url=endpoint, aws_access_key_id=account, aws_secret_access_key='local', region_name=region, config=Config(retries={'max_attempts': 0}))
    return client, process, database, binary


def public_key(key):
    return key.public_key().public_bytes(serialization.Encoding.OpenSSH, serialization.PublicFormat.OpenSSH)


def colon_digest(algorithm, data):
    return ':'.join(f'{b:02x}' for b in algorithm(data).digest())


def load_ppk(material, comment):
    lines = iter(material.decode().splitlines())
    algorithm = next(lines).removeprefix('PuTTY-User-Key-File-2: ')
    assert algorithm in ('ssh-rsa', 'ssh-ed25519')
    assert next(lines) == 'Encryption: none'
    assert next(lines) == 'Comment: '+comment
    blobs = []
    for header in ('Public-Lines', 'Private-Lines'):
        count = int(next(lines).removeprefix(header+': '))
        rows = [next(lines) for _ in range(count)]
        assert all(len(row) == 64 for row in rows[:-1]) and 0 < len(rows[-1]) <= 64
        blobs.append(base64.b64decode(''.join(rows), validate=True))
    public, private = blobs
    payload = b''.join(len(field).to_bytes(4, 'big')+field for field in (algorithm.encode(), b'none', comment.encode(), public, private))
    expected = hmac.new(hashlib.sha1(b'putty-private-key-file-mac-key').digest(), payload, hashlib.sha1).hexdigest()
    assert next(lines) == 'Private-MAC: '+expected
    assert list(lines) == [] and material.endswith(b'\n')
    fields = []
    while private:
        length = int.from_bytes(private[:4], 'big')
        assert length <= len(private)-4
        fields.append(private[4:4+length]); private = private[4+length:]
    if algorithm == 'ssh-rsa':
        assert len(fields) == 4
        d, p, q, iqmp = [int.from_bytes(field, 'big', signed=True) for field in fields]
        assert p > q and all(value > 0 for value in (d, p, q, iqmp))
        pub = serialization.load_ssh_public_key(algorithm.encode()+b' '+base64.b64encode(public)).public_numbers()
        key = rsa.RSAPrivateNumbers(p, q, d, rsa.rsa_crt_dmp1(d,p), rsa.rsa_crt_dmq1(d,q), iqmp, pub).private_key()
    else:
        assert len(fields) == 1 and len(fields[0]) == 32
        key = ed25519.Ed25519PrivateKey.from_private_bytes(fields[0])
    assert public_key(key).split()[1] == base64.b64encode(public)
    return key


@pytest.mark.parametrize('kind,form', [('rsa','openssh'), ('rsa','pem'), ('rsa','der'), ('rsa','rfc4716'), ('ed25519','openssh')])
def test_import_formats_fingerprints_and_public_key(api, keys, kind, form, name):
    client, _, _, _ = api; ec2 = client(); key = keys[kind]; public = public_key(key)
    if form == 'openssh': material = public+b' developer@example.test\n'
    elif form == 'pem': material = key.public_key().public_bytes(serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo)
    elif form == 'der': material = base64.b64encode(key.public_key().public_bytes(serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo))
    else: material = b'---- BEGIN SSH2 PUBLIC KEY ----\nComment: "development key"\n'+public.split()[1]+b'\n---- END SSH2 PUBLIC KEY ----\n'
    created = ec2.import_key_pair(KeyName=name, PublicKeyMaterial=material, TagSpecifications=[{'ResourceType':'key-pair','Tags':[{'Key':'Environment','Value':'local'}]}])
    expected = colon_digest(hashlib.md5, key.public_key().public_bytes(serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo)) if kind == 'rsa' else base64.b64encode(hashlib.sha256(base64.b64decode(public.split()[1])).digest()).decode()
    assert created['KeyFingerprint'] == expected
    described = ec2.describe_key_pairs(KeyNames=[name], IncludePublicKey=True)['KeyPairs'][0]
    assert described['PublicKey'].encode() == public
    assert described['KeyType'] == kind and described['KeyFingerprint'] == expected
    assert described['Tags'] == [{'Key':'Environment','Value':'local'}]
    assert 'CreateTime' in described and 'KeyMaterial' not in described
    assert 'PublicKey' not in ec2.describe_key_pairs(KeyPairIds=[created['KeyPairId']])['KeyPairs'][0]
    ec2.delete_key_pair(KeyPairId=created['KeyPairId'])
    assert ec2.delete_key_pair(KeyName=name)['Return']
    with pytest.raises(ClientError) as error: ec2.describe_key_pairs(KeyNames=[name])
    assert error.value.response['Error']['Code'] == 'InvalidKeyPair.NotFound'


@pytest.mark.parametrize('kind', ['rsa','ed25519'])
@pytest.mark.parametrize('form', ['pem','ppk'])
def test_created_key_is_usable_private_material_is_returned_once_and_restart_keeps_public(api, emulator, kind, form, name):
    client, process, database, binary = api; ec2 = client()
    created = ec2.create_key_pair(KeyName=name, KeyType=kind, KeyFormat=form)
    material = created['KeyMaterial'].encode()
    private = load_ppk(material, name) if form == 'ppk' else serialization.load_pem_private_key(material, password=None) if kind == 'rsa' else serialization.load_ssh_private_key(material, password=None)
    public = public_key(private)
    expected = colon_digest(hashlib.sha1, private.private_bytes(serialization.Encoding.DER, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())) if kind == 'rsa' else base64.b64encode(hashlib.sha256(base64.b64decode(public.split()[1])).digest()).decode()
    assert created['KeyFingerprint'] == expected
    if kind == 'rsa':
        assert private.key_size == 2048
        if form == 'pem': assert material.startswith(b'-----BEGIN RSA PRIVATE KEY-----')
    with sqlite3.connect(database) as db:
        stored = db.execute("SELECT document FROM ec2_resources WHERE kind='key-pair'").fetchone()[0]
        assert 'PRIVATE KEY' not in stored and 'PuTTY' not in stored and 'keyMaterial' not in stored and material.decode() not in stored
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    record = ec2.describe_key_pairs(KeyNames=[name], IncludePublicKey=True)['KeyPairs'][0]
    assert record['PublicKey'].encode() == public and record['KeyFingerprint'] == expected
    assert record['KeyPairId'] == created['KeyPairId'] and 'KeyMaterial' not in record
    ec2.delete_key_pair(KeyName=name)


def test_duplicate_names_tags_filters_and_account_region_isolation(api, keys, name):
    client, _, _, _ = api; ec2 = client(); public = public_key(keys['ed25519'])
    def create(_):
        try: return ec2.import_key_pair(KeyName=name, PublicKeyMaterial=public)
        except ClientError as error:
            assert error.response['Error']['Code'] == 'InvalidKeyPair.Duplicate'
    with ThreadPoolExecutor(max_workers=8) as pool: results = list(pool.map(create, range(8)))
    created = [r for r in results if r is not None]; assert len(created) == 1
    kid = created[0]['KeyPairId']
    ec2.create_tags(Resources=[kid], Tags=[{'Key':'Environment','Value':'local'}])
    for kind, value in [('key-name',name[:-2]+'??'),('key-pair-id',kid),('key-type','ed25519'),('fingerprint',created[0]['KeyFingerprint']),('tag-key','Environment'),('tag:Environment','local')]:
        assert [k['KeyPairId'] for k in ec2.describe_key_pairs(Filters=[{'Name':kind,'Values':[value]}])['KeyPairs']] == [kid]
    assert ec2.describe_key_pairs(Filters=[{'Name':'key-name','Values':[name]},{'Name':'tag:Environment','Values':['remote']}])['KeyPairs'] == []
    tags = ec2.describe_tags(Filters=[{'Name':'resource-id','Values':[kid]}])['Tags']
    assert tags == [{'Key':'Environment','ResourceId':kid,'ResourceType':'key-pair','Value':'local'}]
    ec2.delete_tags(Resources=[kid], Tags=[{'Key':'Environment'}])
    assert ec2.describe_key_pairs(KeyPairIds=[kid])['KeyPairs'][0]['Tags'] == []
    for other in [client(account='999999999999'),client(region='us-west-2')]:
        assert other.describe_key_pairs()['KeyPairs'] == []
        other.import_key_pair(KeyName=name, PublicKeyMaterial=public)
        assert other.delete_key_pair(KeyPairId=kid)['Return']
        assert len(other.describe_key_pairs()['KeyPairs']) == 1
        other.delete_key_pair(KeyName=name)
    assert ec2.describe_key_pairs(KeyNames=[name])['KeyPairs'][0]['KeyPairId'] == kid
    ec2.delete_key_pair(KeyName=name)


def test_invalid_imports_and_names_leave_no_key_pairs(api, keys, name):
    client, _, _, _ = api; ec2 = client(); public = public_key(keys['rsa'])
    ecdsa = ec.generate_private_key(ec.SECP256R1())
    malformed = [b'not a public key', public+b'\n'+public, public+b'\ncommand="unsafe" '+public,
                 base64.b64encode(public), b'ssh-rsa AAAA', public_key(ecdsa),
                 keys['rsa'].private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()),
                 b'---- BEGIN SSH2 PUBLIC KEY ----\n'+public_key(keys['ed25519']).split()[1]+b'\n---- END SSH2 PUBLIC KEY ----',
                 public.split()[0]+b' '+base64.b64encode(base64.b64decode(public.split()[1])+b'garbage')]
    for value in malformed:
        with pytest.raises(ClientError) as error: ec2.import_key_pair(KeyName=name, PublicKeyMaterial=value)
        assert error.value.response['Error']['Code'] == 'InvalidKey.Format'
    for value in ['leading ', ' trailing', 'non-ascii-λ', 'x'*256, 'line\nbreak']:
        with pytest.raises(ClientError) as error: ec2.import_key_pair(KeyName=value, PublicKeyMaterial=public)
        assert error.value.response['Error']['Code'] == 'InvalidParameterValue'
    for arguments in [{'KeyType':'ecdsa'},{'KeyFormat':'invalid'},{'KeyFormat':'PPK'}]:
        with pytest.raises(ClientError): ec2.create_key_pair(KeyName=name, **arguments)
    assert ec2.describe_key_pairs()['KeyPairs'] == []


def test_import_accepts_1024_bit_rsa(api, name):
    client, _, _, _ = api; ec2 = client()
    key = rsa.generate_private_key(public_exponent=65537, key_size=1024)
    ec2.import_key_pair(KeyName=name, PublicKeyMaterial=public_key(key))
    assert ec2.describe_key_pairs(KeyNames=[name], IncludePublicKey=True)['KeyPairs'][0]['PublicKey'].encode() == public_key(key)


@pytest.mark.parametrize('bits', [1024, 4096, 8192, 16384])
def test_rsa_public_size_limits_agree_across_formats(api, bits, name):
    client, _, _, _ = api; api = client()
    # Public-key parsing needs no expensive private-key generation.
    public = rsa.RSAPublicNumbers(65537, (1 << (bits-1)) + 123456789).public_key()
    openssh = public.public_bytes(serialization.Encoding.OpenSSH, serialization.PublicFormat.OpenSSH)
    der = public.public_bytes(serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo)
    formats = [openssh, base64.b64encode(der), public.public_bytes(serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo)]
    for index, material in enumerate(formats):
        created = api.import_key_pair(KeyName=f'{name}-{index}', PublicKeyMaterial=material)
        assert created['KeyFingerprint'] == colon_digest(hashlib.md5, der)
        assert api.describe_key_pairs(KeyNames=[f'{name}-{index}'], IncludePublicKey=True)['KeyPairs'][0]['PublicKey'].encode() == openssh


def test_malformed_rsa_der_and_filter_errors(api, keys, name):
    client, _, _, _ = api; api = client()
    public = keys['rsa'].public_key()
    der = public.public_bytes(serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo)
    bad_bits = bytearray(der); bad_bits[23] = 1
    extra_pem = public.public_bytes(serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo)*2
    for material in [base64.b64encode(bad_bits), base64.b64encode(der+b'trailing'), extra_pem]:
        with pytest.raises(ClientError) as error: api.import_key_pair(KeyName=name, PublicKeyMaterial=material)
        assert error.value.response['Error']['Code'] == 'InvalidKey.Format'
    for bits in [768, 16385]:
        public = rsa.RSAPublicNumbers(65537, (1 << (bits-1)) + 123456789).public_key()
        with pytest.raises(ClientError) as error:
            api.import_key_pair(KeyName=name, PublicKeyMaterial=public.public_bytes(serialization.Encoding.OpenSSH, serialization.PublicFormat.OpenSSH))
        assert error.value.response['Error']['Code'] == 'InvalidKey.Format'
    with pytest.raises(ClientError) as error: api.describe_key_pairs(Filters=[{'Name':'owner-id','Values':['123456789012']}])
    assert error.value.response['Error']['Code'] == 'InvalidParameterValue'
    assert api.describe_key_pairs()['KeyPairs'] == []


def test_selectors_validate_before_lookup_and_failed_deletes_preserve_keys(api, keys, name):
    client, _, _, _ = api; api = client()
    created = api.import_key_pair(KeyName=name, PublicKeyMaterial=public_key(keys['ed25519']))
    kid = created['KeyPairId']
    assert len(api.describe_key_pairs(KeyPairIds=[kid,kid])['KeyPairs']) == 1
    for bad in ['not-key-id', 'key-xyz', 'key-ABCDEF12', 'key-012345678']:
        for operation, kwargs in [(api.describe_key_pairs, {'KeyNames':['absent'], 'KeyPairIds':[bad]}), (api.delete_key_pair, {'KeyPairId':bad})]:
            with pytest.raises(ClientError) as error: operation(**kwargs)
            assert error.value.response['Error']['Code'] == 'InvalidParameterValue'
    for bad in ['space ', 'λ', 'x'*256]:
        for operation, kwargs in [(api.describe_key_pairs, {'KeyNames':[bad]}), (api.delete_key_pair, {'KeyName':bad})]:
            with pytest.raises(ClientError) as error: operation(**kwargs)
            assert error.value.response['Error']['Code'] == 'InvalidParameterValue'
    with pytest.raises(ClientError) as error: api.delete_key_pair(KeyPairId=kid, KeyName='different')
    assert error.value.response['Error']['Code'] == 'InvalidParameterCombination'
    with pytest.raises(ClientError) as error: api.delete_key_pair()
    assert error.value.response['Error']['Code'] == 'MissingParameter'
    assert api.describe_key_pairs(KeyNames=[name])['KeyPairs'][0]['KeyPairId'] == kid
    api.delete_key_pair(KeyPairId=kid, KeyName=name)


@pytest.mark.parametrize('kind', ['rsa','ed25519'])
def test_puttygen_reads_generated_key_and_rejects_tampering(api, tmp_path, kind, name):
    puttygen = os.environ.get('AWS_MOCK_PUTTYGEN') or shutil.which('puttygen') or str(Path('.tools/putty/usr/bin/puttygen').resolve())
    if not Path(puttygen).is_file(): pytest.skip('PuTTYgen is required')
    client, _, _, _ = api; ec2 = client()
    created = ec2.create_key_pair(KeyName=name, KeyType=kind, KeyFormat='ppk')
    ppk = tmp_path/'identity.ppk'; ppk.write_text(created['KeyMaterial']); ppk.chmod(0o600)
    converted = tmp_path/'identity.openssh'
    result = subprocess.run([puttygen,str(ppk),'-O','private-openssh-new','-o',str(converted)],capture_output=True,text=True,timeout=10)
    assert result.returncode == 0, result.stderr
    key = serialization.load_ssh_private_key(converted.read_bytes(), password=None)
    described = ec2.describe_key_pairs(KeyNames=[name], IncludePublicKey=True)['KeyPairs'][0]
    assert public_key(key).decode() == described['PublicKey']
    expected = colon_digest(hashlib.sha1, key.private_bytes(serialization.Encoding.DER, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())) if kind == 'rsa' else base64.b64encode(hashlib.sha256(base64.b64decode(public_key(key).split()[1])).digest()).decode()
    assert created['KeyFingerprint'] == expected
    ppk.write_text(created['KeyMaterial'].replace('Comment: '+name, 'Comment: tampered'))
    rejected = subprocess.run([puttygen,str(ppk),'-O','private-openssh-new','-o',str(tmp_path/'invalid')],capture_output=True,text=True,timeout=10)
    assert rejected.returncode != 0 and 'MAC' in rejected.stderr
    ec2.delete_key_pair(KeyName=name)


def test_named_reads_keep_filters_selectors_scope_and_restart_in_large_catalog(api, emulator, keys):
    import json
    client, process, database, binary = api; ec2 = client()
    created = [ec2.import_key_pair(KeyName=name,PublicKeyMaterial=public_key(keys['ed25519'])) for name in ['selected-a','selected-b']]
    ids = [key['KeyPairId'] for key in created]
    ec2.create_tags(Resources=[ids[0]],Tags=[{'Key':'select','Value':'yes'}])
    with sqlite3.connect(database) as db:
        document = json.loads(db.execute("SELECT document FROM ec2_resources WHERE id=?",(ids[0],)).fetchone()[0])
        for n in range(1000):
            row = dict(document,keyPairId=f'key-{n:017x}',keyName=f'unrelated-{n}')
            db.execute("INSERT INTO ec2_resources(account,region,kind,id,document) VALUES ('123456789012','us-east-1','key-pair',?,?)",(row['keyPairId'],json.dumps(row)))
    def check():
        rows = ec2.describe_key_pairs(KeyNames=['selected-b','selected-a','selected-b'])['KeyPairs']
        assert [row['KeyPairId'] for row in rows] == sorted(ids)
        rows = ec2.describe_key_pairs(KeyNames=['selected-a','selected-b'],Filters=[{'Name':'tag:select','Values':['yes']}])['KeyPairs']
        assert [row['KeyPairId'] for row in rows] == [ids[0]]
        assert ec2.describe_key_pairs(KeyNames=['selected-a'],KeyPairIds=[ids[1]])['KeyPairs'] == []
        assert [row['KeyPairId'] for row in ec2.describe_key_pairs(KeyNames=['selected-a'],KeyPairIds=ids)['KeyPairs']] == [ids[0]]
        for arguments in [dict(KeyNames=['selected-a','absent']), dict(KeyNames=['absent'],KeyPairIds=[ids[0]]),dict(KeyNames=['selected-a'],KeyPairIds=['key-fffffffffffffffff'])]:
            with pytest.raises(ClientError) as error: ec2.describe_key_pairs(**arguments)
            assert error.value.response['Error']['Code'] == 'InvalidKeyPair.NotFound'
    check()
    for other in [client(account='999999999999'),client(region='us-west-2')]:
        with pytest.raises(ClientError) as error: other.describe_key_pairs(KeyNames=['selected-a'])
        assert error.value.response['Error']['Code'] == 'InvalidKeyPair.NotFound'
        other.import_key_pair(KeyName='selected-a',PublicKeyMaterial=public_key(keys['rsa']))
        assert other.describe_key_pairs(KeyNames=['selected-a'],IncludePublicKey=True)['KeyPairs'][0]['PublicKey'].encode() == public_key(keys['rsa'])
    # Existing databases acquire the name index without replacing their keys.
    process.terminate(); process.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('DROP INDEX ec2_keys_by_name')
    emulator(executable=binary); check()
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT 1 FROM sqlite_master WHERE type='index' AND name='ec2_keys_by_name'").fetchone()
    ec2.delete_key_pair(KeyName='selected-a')
    ec2.import_key_pair(KeyName='selected-a',PublicKeyMaterial=public_key(keys['rsa']))
    assert ec2.describe_key_pairs(KeyNames=['selected-a'],IncludePublicKey=True)['KeyPairs'][0]['PublicKey'].encode() == public_key(keys['rsa'])


@pytest.mark.parametrize('kind', ['rsa','ed25519'])
def test_concurrent_creates_keep_one_private_key_and_validate_duplicates(api, kind, name):
    from threading import Barrier
    client, _, _, _ = api; ec2 = client(); ready = Barrier(6)
    def create(_):
        ready.wait(timeout=10)
        try: return ec2.create_key_pair(KeyName=name,KeyType=kind,KeyFormat='ppk')
        except ClientError as error:
            assert error.response['Error']['Code'] == 'InvalidKeyPair.Duplicate'
    with ThreadPoolExecutor(max_workers=6) as pool: results = list(pool.map(create,range(6)))
    created = [result for result in results if result is not None]; assert len(created) == 1
    private = load_ppk(created[0]['KeyMaterial'].encode(),name)
    before = ec2.describe_key_pairs(KeyNames=[name],IncludePublicKey=True)['KeyPairs'][0]
    assert before['PublicKey'].encode() == public_key(private)
    for arguments, code in [({},'InvalidKeyPair.Duplicate'),({'KeyType':'invalid'},'InvalidParameterValue'),({'KeyFormat':'invalid'},'InvalidParameterValue')]:
        with pytest.raises(ClientError) as error: ec2.create_key_pair(KeyName=name,**arguments)
        assert error.value.response['Error']['Code'] == code
    assert ec2.describe_key_pairs(KeyNames=[name],IncludePublicKey=True)['KeyPairs'] == [before]
    ec2.delete_key_pair(KeyName=name)
