import json
import os
import sqlite3
import uuid

import pytest
from botocore.exceptions import ClientError
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from test_kms_mac import client


def test_existing_symmetric_envelopes_remain_interoperable_after_crypto_dispatch_changes(emulator):
    binary = os.environ.get('AWS_MOCK_KMS_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint)
    source, target = [api.create_key()['KeyMetadata'] for _ in range(2)]
    api.create_alias(AliasName='alias/legacy', TargetKeyId=source['KeyId'])
    with sqlite3.connect(database) as db:
        materials = dict(db.execute('SELECT id,material FROM kms_keys'))
    context = {'tenant': 'local', 'text': 'λ\n\u0000'}
    aad = json.dumps(context, sort_keys=True, ensure_ascii=False, separators=(',', ':')).encode()
    plaintext, nonce = b'existing encrypted application data', bytes(range(12))
    # Independently construct the existing AMK1 wire format, including its UUID and context.
    legacy = b'AMK1' + uuid.UUID(source['KeyId']).bytes + nonce + AESGCM(materials[source['KeyId']]).encrypt(nonce, plaintext, aad)
    for identifier in [None, source['KeyId'], source['Arn'], 'alias/legacy']:
        args = {} if identifier is None else {'KeyId': identifier}
        response = api.decrypt(CiphertextBlob=legacy, EncryptionContext=context, **args)
        assert response['Plaintext'] == plaintext and response['KeyId'] == source['Arn']
    with pytest.raises(ClientError, match='IncorrectKeyException'):
        api.decrypt(KeyId=target['KeyId'], CiphertextBlob=legacy, EncryptionContext=context)
    moved = api.re_encrypt(CiphertextBlob=legacy, SourceKeyId='alias/legacy', SourceEncryptionContext=context,
        DestinationKeyId=target['Arn'], DestinationEncryptionContext={'new': 'context'})['CiphertextBlob']
    assert moved[:20] == b'AMK2' + uuid.UUID(target['KeyId']).bytes
    assert AESGCM(materials[target['KeyId']]).decrypt(moved[52:64], moved[64:], moved[:52] + b'{"new":"context"}') == plaintext
    api.update_alias(AliasName='alias/legacy', TargetKeyId=target['KeyId'])
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    assert api.decrypt(CiphertextBlob=legacy, EncryptionContext=context)['Plaintext'] == plaintext
    with pytest.raises(ClientError, match='IncorrectKeyException'):
        api.decrypt(KeyId='alias/legacy', CiphertextBlob=legacy, EncryptionContext=context)
    for blob, changed_context in [(legacy[:47], context), (legacy[:-1] + bytes([legacy[-1] ^ 1]), context), (legacy, {})]:
        with pytest.raises(ClientError, match='InvalidCiphertextException'):
            api.decrypt(CiphertextBlob=blob, EncryptionContext=changed_context)
