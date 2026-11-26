import base64
import hashlib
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
def test_created_key_is_usable_private_material_is_returned_once_and_restart_keeps_public(api, emulator, kind, name):
    client, process, database, binary = api; ec2 = client()
    created = ec2.create_key_pair(KeyName=name, KeyType=kind)
    material = created['KeyMaterial'].encode()
    private = serialization.load_pem_private_key(material, password=None) if kind == 'rsa' else serialization.load_ssh_private_key(material, password=None)
    public = public_key(private)
    expected = colon_digest(hashlib.sha1, private.private_bytes(serialization.Encoding.DER, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())) if kind == 'rsa' else base64.b64encode(hashlib.sha256(base64.b64decode(public.split()[1])).digest()).decode()
    assert created['KeyFingerprint'] == expected
    if kind == 'rsa': assert private.key_size == 2048 and material.startswith(b'-----BEGIN RSA PRIVATE KEY-----')
    with sqlite3.connect(database) as db:
        stored = db.execute("SELECT document FROM ec2_resources WHERE kind='key-pair'").fetchone()[0]
        assert 'PRIVATE KEY' not in stored and 'keyMaterial' not in stored and material.decode() not in stored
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
    for arguments in [{'KeyType':'ecdsa'},{'KeyFormat':'ppk'}]:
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
