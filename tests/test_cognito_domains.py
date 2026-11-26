import os
import sqlite3

from test_cognito import client, failure
from test_cognito_auth import create


def test_prefix_domain_ownership_pool_updates_scope_and_restart(emulator):
    binary = os.environ.get('AWS_MOCK_COGNITO_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    api = client(endpoint)
    pool = api.create_user_pool(PoolName='domain')['UserPool']['Id']
    create(api, pool)
    domain = 'development-identity'
    response = api.create_user_pool_domain(UserPoolId=pool, Domain=domain)
    assert response['ManagedLoginVersion'] == 1
    details = api.describe_user_pool_domain(Domain=domain)['DomainDescription']
    assert details['UserPoolId'] == pool and details['AWSAccountId'] == '123456789012'
    assert details['Status'] == 'ACTIVE' and 'CloudFrontDistribution' not in details
    other_pool = api.create_user_pool(PoolName='other')['UserPool']['Id']
    failure('InvalidParameterException', api.create_user_pool_domain, UserPoolId=other_pool, Domain=domain)
    failure('InvalidParameterException', api.create_user_pool_domain, UserPoolId=pool, Domain='second-domain')
    failure('ResourceNotFoundException', api.delete_user_pool_domain, UserPoolId=other_pool, Domain=domain)
    failure('InvalidParameterException', api.delete_user_pool, UserPoolId=pool)
    other = client(endpoint, account='999999999999')
    assert other.describe_user_pool_domain(Domain=domain)['DomainDescription'] == {}
    alternate = other.create_user_pool(PoolName='alternate')['UserPool']['Id']
    failure('InvalidParameterException', other.create_user_pool_domain, UserPoolId=alternate, Domain=domain)
    west = client(endpoint, region='us-west-2')
    western_pool = west.create_user_pool(PoolName='western')['UserPool']['Id']
    west.create_user_pool_domain(UserPoolId=western_pool, Domain=domain)
    assert west.describe_user_pool_domain(Domain=domain)['DomainDescription']['UserPoolId'] == western_pool
    api.update_user_pool(UserPoolId=pool, DeletionProtection='ACTIVE')
    stored = api.describe_user_pool(UserPoolId=pool)['UserPool']
    assert stored['Domain'] == domain and stored['EstimatedNumberOfUsers'] == 1
    api.update_user_pool_domain(UserPoolId=pool, Domain=domain, ManagedLoginVersion=2)
    failure('InvalidParameterException', api.update_user_pool_domain, UserPoolId=pool, Domain=domain, ManagedLoginVersion=3)
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    assert api.describe_user_pool_domain(Domain=domain)['DomainDescription']['ManagedLoginVersion'] == 2
    api.delete_user_pool_domain(UserPoolId=pool, Domain=domain)
    assert api.describe_user_pool_domain(Domain=domain)['DomainDescription'] == {}
    assert 'Domain' not in api.describe_user_pool(UserPoolId=pool)['UserPool']
    assert west.describe_user_pool_domain(Domain=domain)['DomainDescription']['UserPoolId'] == western_pool
    api.update_user_pool(UserPoolId=pool, DeletionProtection='INACTIVE')
    api.delete_user_pool(UserPoolId=pool)
    other.create_user_pool_domain(UserPoolId=alternate, Domain=domain)
    assert other.describe_user_pool_domain(Domain=domain)['DomainDescription']['UserPoolId'] == alternate


def test_domain_validation_and_failed_pool_link_writes_are_atomic(emulator):
    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_COGNITO_BINARY'))
    api = client(endpoint)
    pool = api.create_user_pool(PoolName='atomic-domain')['UserPool']['Id']
    for name in ['UPPER', '-leading', 'trailing-', 'has space', 'cognito-reserved']:
        failure('InvalidParameterException', api.create_user_pool_domain, UserPoolId=pool, Domain=name)
    failure('NotImplemented', api.create_user_pool_domain, UserPoolId=pool, Domain='login.example.com',
            CustomDomainConfig={'CertificateArn': 'arn:aws:acm:us-east-1:123456789012:certificate/local'})
    domain = 'atomic-domain'
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_pool_link BEFORE UPDATE ON cognito_resources WHEN NEW.kind='pool' BEGIN SELECT RAISE(ABORT,'test failure'); END")
    failure('InternalError', api.create_user_pool_domain, UserPoolId=pool, Domain=domain)
    assert api.describe_user_pool_domain(Domain=domain)['DomainDescription'] == {}
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_pool_link')
    api.create_user_pool_domain(UserPoolId=pool, Domain=domain)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_pool_link BEFORE UPDATE ON cognito_resources WHEN NEW.kind='pool' BEGIN SELECT RAISE(ABORT,'test failure'); END")
    failure('InternalError', api.delete_user_pool_domain, UserPoolId=pool, Domain=domain)
    assert api.describe_user_pool_domain(Domain=domain)['DomainDescription']['UserPoolId'] == pool
    assert api.describe_user_pool(UserPoolId=pool)['UserPool']['Domain'] == domain
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_pool_link')
    api.delete_user_pool_domain(UserPoolId=pool, Domain=domain)
    api.delete_user_pool(UserPoolId=pool)
