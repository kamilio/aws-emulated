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
