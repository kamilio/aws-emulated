from concurrent.futures import ThreadPoolExecutor
import os
import time

from test_kms_mac import client


def test_single_worker_cli_serves_other_keys_during_rsa_creation(emulator, monkeypatch):
    monkeypatch.setenv('TOKIO_WORKER_THREADS', '1')
    binary = os.environ.get('AWS_MOCK_KMS_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    api = client(endpoint)
    existing = api.create_key()['KeyMetadata']['KeyId']
    before = api.list_keys()['Keys']
    with ThreadPoolExecutor(max_workers=1) as pool:
        generation = pool.submit(client(endpoint).create_key, KeySpec='RSA_4096', KeyUsage='ENCRYPT_DECRYPT')
        time.sleep(.1)
        start = time.perf_counter()
        during = api.list_keys()['Keys']
        latency = time.perf_counter() - start
        created = generation.result(timeout=120)['KeyMetadata']
    assert latency < 2, f'Unrelated key listing blocked for {latency:.3f}s'
    assert during == before
    assert {key['KeyId'] for key in api.list_keys()['Keys']} == {key['KeyId'] for key in before} | {created['KeyId']}
    assert api.get_public_key(KeyId=created['KeyId'])['KeySpec'] == 'RSA_4096'
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    assert api.describe_key(KeyId=created['KeyId'])['KeyMetadata'] == created
