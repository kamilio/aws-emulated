"""Native SMS settings and simulated sandbox OTP; never sends SMS."""
import sqlite3
import time
import pytest
from botocore.exceptions import ClientError
from test_sns import client


def error(code, call, **kwargs):
    with pytest.raises(ClientError) as caught:call(**kwargs)
    assert caught.value.response['Error']['Code']==code,caught.value.response


def test_sms_attributes_defaults_filters_atomic_validation_scope_and_restart(emulator):
    process,url,_=emulator();api=client(url,'sns')
    defaults=api.get_sms_attributes()['attributes'];assert defaults['DefaultSMSType']=='Promotional'
    values={'DefaultSMSType':'Transactional','DefaultSenderID':'LocalTest','MonthlySpendLimit':'12.50','DeliveryStatusSuccessSamplingRate':'25','DeliveryStatusIAMRole':'arn:aws:iam::000000000000:role/sms','UsageReportS3Bucket':'local-sms-reports'}
    api.set_sms_attributes(attributes=values)
    assert api.get_sms_attributes()['attributes']==values
    assert api.get_sms_attributes(attributes=['DefaultSenderID'])['attributes']=={'DefaultSenderID':'LocalTest'}
    for changes in [{'DefaultSMSType':'Bulk'},{'DefaultSenderID':'12345'},{'MonthlySpendLimit':'NaN'},{'DeliveryStatusSuccessSamplingRate':'101'},{'UsageReportS3Bucket':'INVALID'},{'Other':'value'},{'DefaultSenderID':'Changed','MonthlySpendLimit':'-1'}]:
        error('InvalidParameter',api.set_sms_attributes,attributes=changes)
        assert api.get_sms_attributes()['attributes']==values
    assert client(url,'sns',account='111111111111').get_sms_attributes()['attributes']==defaults
    assert client(url,'sns',region='us-west-2').get_sms_attributes()['attributes']==defaults
    process.kill();process.wait(timeout=10);emulator()
    assert api.get_sms_attributes()['attributes']==values


def test_sms_sandbox_confirmation_expiry_cooldown_scope_pagination_and_restart(emulator):
    process,url,db=emulator();api=client(url,'sns')
    assert api.get_sms_sandbox_account_status()['IsInSandbox'] is True
    assert api.list_sms_sandbox_phone_numbers()['PhoneNumbers']==[]
    phones=['+12025550101','+12025550102','+12025550103']
    for phone in phones:api.create_sms_sandbox_phone_number(PhoneNumber=phone,LanguageCode='en-US')
    page=api.list_sms_sandbox_phone_numbers(MaxResults=1);assert page['PhoneNumbers']==[{'PhoneNumber':phones[0],'Status':'Pending'}]
    second=api.list_sms_sandbox_phone_numbers(MaxResults=2,NextToken=page['NextToken'])
    assert [r['PhoneNumber'] for r in second['PhoneNumbers']]==phones[1:] and 'NextToken' not in second
    for other in [client(url,'sns',account='111111111111'),client(url,'sns',region='us-west-2')]:
        assert other.list_sms_sandbox_phone_numbers()['PhoneNumbers']==[]
        error('InvalidParameter',other.list_sms_sandbox_phone_numbers,NextToken=page['NextToken'])
    error('VerificationException',api.verify_sms_sandbox_phone_number,PhoneNumber=phones[0],OneTimePassword='123456')
    api.verify_sms_sandbox_phone_number(PhoneNumber=phones[0],OneTimePassword='000000')
    error('UserErrorException',api.delete_sms_sandbox_phone_number,PhoneNumber=phones[0])
    with sqlite3.connect(db) as connection:connection.execute('UPDATE sns_sms_sandbox_numbers SET otp_created=? WHERE phone=?',(int(time.time())-901,phones[1]))
    error('VerificationException',api.verify_sms_sandbox_phone_number,PhoneNumber=phones[1],OneTimePassword='000000')
    api.create_sms_sandbox_phone_number(PhoneNumber=phones[1]);api.verify_sms_sandbox_phone_number(PhoneNumber=phones[1],OneTimePassword='000000')
    process.kill();process.wait(timeout=10);emulator()
    assert [row['Status'] for row in api.list_sms_sandbox_phone_numbers()['PhoneNumbers']]==['Verified','Verified','Pending']
    # Advance persisted lifecycle timestamps instead of sleeping through the cooldown.
    with sqlite3.connect(db) as connection:connection.execute('UPDATE sns_sms_sandbox_numbers SET created=?,otp_created=?',(int(time.time())-86401,int(time.time())-86401))
    for phone in phones:api.delete_sms_sandbox_phone_number(PhoneNumber=phone)
    error('ResourceNotFoundException',api.delete_sms_sandbox_phone_number,PhoneNumber=phones[0])
    assert api.list_sms_sandbox_phone_numbers()['PhoneNumbers']==[]


def test_sandbox_limits_and_validation(emulator):
    _,url,_=emulator();api=client(url,'sns')
    for phone in ['+123','letters','1234567890']:
        error('InvalidParameter',api.create_sms_sandbox_phone_number,PhoneNumber=phone)
    error('InvalidParameter',api.create_sms_sandbox_phone_number,PhoneNumber='+12025550100',LanguageCode='unknown')
    for index in range(10):api.create_sms_sandbox_phone_number(PhoneNumber='+120255501'+str(index).zfill(2))
    error('UserErrorException',api.create_sms_sandbox_phone_number,PhoneNumber='+12025550200')
    api.create_sms_sandbox_phone_number(PhoneNumber='+12025550100')
    assert len(api.list_sms_sandbox_phone_numbers()['PhoneNumbers'])==10


def test_carrier_opt_out_pages_and_opt_in_cooldown(emulator):
    process, url, database = emulator()
    api = client(url, 'sns')
    numbers = [f'+1202555{i:04}' for i in range(101)]
    first = numbers[0]
    assert not api.check_if_phone_number_is_opted_out(phoneNumber=first)['isOptedOut']
    error('InvalidParameter', api.check_if_phone_number_is_opted_out, phoneNumber='invalid')
    # Simulate STOP events from the carrier. SNS has no API to generate them.
    with sqlite3.connect(database) as db:
        db.executemany("INSERT INTO sns_sms_opt_outs(partition,account,region,phone) VALUES('aws','000000000000','us-east-1',?)",
                       [(number,) for number in numbers])
    page = api.list_phone_numbers_opted_out()
    assert page['phoneNumbers'] == numbers[:100]
    assert api.list_phone_numbers_opted_out(nextToken=page['nextToken'])['phoneNumbers'] == numbers[100:]
    other = client(url, 'sns', account='111111111111')
    error('InvalidParameter', other.list_phone_numbers_opted_out, nextToken=page['nextToken'])
    assert not other.check_if_phone_number_is_opted_out(phoneNumber=first)['isOptedOut']
    assert api.check_if_phone_number_is_opted_out(phoneNumber=first)['isOptedOut']
    api.opt_in_phone_number(phoneNumber=first)
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert not api.check_if_phone_number_is_opted_out(phoneNumber=first)['isOptedOut']
    assert api.list_phone_numbers_opted_out()['phoneNumbers'] == numbers[1:]
    with sqlite3.connect(database) as db:
        db.execute('UPDATE sns_sms_opt_outs SET opted_out=1 WHERE phone=?', (first,))
    error('InvalidParameter', api.opt_in_phone_number, phoneNumber=first)
    with sqlite3.connect(database) as db:
        db.execute('UPDATE sns_sms_opt_outs SET last_opt_in=last_opt_in-30*86400 WHERE phone=?', (first,))
    api.opt_in_phone_number(phoneNumber=first)


def test_originating_numbers_are_distinct_from_sandbox_destinations(emulator):
    _, url, database = emulator()
    api = client(url, 'sns')
    api.create_sms_sandbox_phone_number(PhoneNumber='+12025550199')
    assert api.list_origination_numbers()['PhoneNumbers'] == []
    with sqlite3.connect(database) as db:
        db.executemany("""INSERT INTO sns_sms_origination_numbers VALUES
            ('aws','000000000000','us-east-1',?, '{"Status":"ACTIVE","Iso2CountryCode":"US","NumberCapabilities":["SMS"]}')""",
            [('+12025550101',), ('+12025550100',)])
    page = api.list_origination_numbers(MaxResults=1)
    assert page['PhoneNumbers'] == [{'PhoneNumber': '+12025550100', 'Status': 'ACTIVE',
                                     'Iso2CountryCode': 'US', 'NumberCapabilities': ['SMS']}]
    last = api.list_origination_numbers(NextToken=page['NextToken'])
    assert last['PhoneNumbers'][0]['PhoneNumber'] == '+12025550101'
    assert 'NextToken' not in last
    error('InvalidParameter', api.list_sms_sandbox_phone_numbers, NextToken=page['NextToken'])
    error('InvalidParameter', api.list_origination_numbers, MaxResults=31)
