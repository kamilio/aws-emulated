import os
import sqlite3
import string

import pytest
import requests
from botocore.exceptions import ClientError
from test_sns import client


def test_random_password_defaults_class_requirements_exclusions_and_no_storage(emulator):
    _,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_SECRETS_BINARY'))
    api=client(endpoint,'secretsmanager')
    passwords=[api.get_random_password()['RandomPassword'] for _ in range(8)]
    assert len(set(passwords))==8
    groups=[string.ascii_lowercase,string.ascii_uppercase,string.digits,string.punctuation]
    for password in passwords:
        assert len(password)==32 and all(any(c in group for c in password) for group in groups)
        assert set(password)<=set(''.join(groups))
    password=api.get_random_password(PasswordLength=4096,ExcludeCharacters='aZ0"\\',IncludeSpace=True)['RandomPassword']
    assert len(password)==4096 and not set(password)&set('aZ0"\\') and ' ' in password
    password=api.get_random_password(PasswordLength=5,ExcludeCharacters=string.ascii_lowercase,IncludeSpace=True)['RandomPassword']
    assert len(password)==5 and not set(password)&set(string.ascii_lowercase)
    assert ' ' in password and any(c in string.digits for c in password)
    with sqlite3.connect(database) as db:assert db.execute('SELECT COUNT(*) FROM secrets').fetchone()==(0,)


@pytest.mark.parametrize(('enabled','alphabet'),[('ExcludeLowercase',string.ascii_lowercase),('ExcludeUppercase',string.ascii_uppercase),('ExcludeNumbers',string.digits),('ExcludePunctuation',string.punctuation),('IncludeSpace',' ')])
def test_single_character_class_can_generate_minimum_length(emulator,enabled,alphabet):
    _,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_SECRETS_BINARY'))
    api=client(endpoint,'secretsmanager')
    options={name:True for name in ['ExcludeLowercase','ExcludeUppercase','ExcludeNumbers','ExcludePunctuation']}
    options[enabled]=enabled=='IncludeSpace'
    password=api.get_random_password(PasswordLength=1,**options)['RandomPassword']
    assert len(password)==1 and password in alphabet
    assert len(api.get_random_password(PasswordLength=1,RequireEachIncludedType=False)['RandomPassword'])==1


def test_impossible_requirements_and_malformed_inputs_fail_instead_of_changing_length(emulator):
    _,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_SECRETS_BINARY'))
    api=client(endpoint,'secretsmanager')
    with pytest.raises(ClientError,match='InvalidParameterException'):api.get_random_password(PasswordLength=1)
    for options in [{'PasswordLength':0},{'PasswordLength':4097},{'PasswordLength':1.5},{'PasswordLength':'32'},{'IncludeSpace':'yes'},{'ExcludeCharacters':1},{'ExcludeCharacters':'a'*4097},{'ExcludeCharacters':string.ascii_letters+string.digits+string.punctuation},dict.fromkeys(['ExcludeLowercase','ExcludeUppercase','ExcludeNumbers','ExcludePunctuation'],True)]:
        response=requests.post(endpoint,headers={'X-Amz-Target':'secretsmanager.GetRandomPassword'},json=options,timeout=5)
        assert response.status_code==400 and response.json()['__type']=='InvalidParameterException'
