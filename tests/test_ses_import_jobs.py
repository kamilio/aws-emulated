"""SESv2 imports consume synthetic objects in the local S3 service."""
import csv
import io
import json
from datetime import datetime
from urllib.parse import urlparse

import pytest

from test_rds import error
from test_ses import client
from test_sesv2_contacts import preference, topic


@pytest.fixture
def imports(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint, 'sesv2')
    s3 = client(endpoint, 's3')
    s3.create_bucket(Bucket='local-ses-imports')
    return process, endpoint, api, s3


def create_job(api, s3, key, body, data_format, destination):
    s3.put_object(Bucket='local-ses-imports', Key=key, Body=body.encode())
    source = {'S3Url': f's3://local-ses-imports/{key}', 'DataFormat': data_format}
    job_id = api.create_import_job(ImportDestination=destination, ImportDataSource=source)['JobId']
    job = api.get_import_job(JobId=job_id)
    assert job['JobId'] == job_id
    assert job['ImportDestination'] == destination
    assert job['ImportDataSource'] == source
    assert job['JobStatus'] == 'COMPLETED'
    assert isinstance(job['CreatedTimestamp'], datetime)
    assert job['CompletedTimestamp'] >= job['CreatedTimestamp']
    return job


@pytest.mark.parametrize('data_format', ['CSV', 'JSON'])
def test_suppression_import_put_and_delete(imports, data_format):
    _, _, api, s3 = imports
    emails = ['bounce@example.test', 'complaint@example.test']
    rows = list(zip(emails, ['BOUNCE', 'COMPLAINT']))
    body = ''.join(f'{email},{reason}\n' for email, reason in rows) if data_format == 'CSV' else '\n'.join(
        json.dumps({'emailAddress': email, 'reason': reason}) for email, reason in rows)
    destination = {'SuppressionListDestination': {'SuppressionListImportAction': 'PUT'}}
    job = create_job(api, s3, 'suppression-put', body, data_format, destination)
    assert job['ProcessedRecordsCount'] == 2
    assert job['FailedRecordsCount'] == 0
    for email, reason in rows:
        assert api.get_suppressed_destination(EmailAddress=email)['SuppressedDestination']['Reason'] == reason
    # PUT updates an existing address, just like PutSuppressedDestination.
    update = 'bounce@example.test,COMPLAINT\n' if data_format == 'CSV' else json.dumps(
        {'emailAddress': emails[0], 'reason': 'COMPLAINT'})
    create_job(api, s3, 'suppression-update', update, data_format, destination)
    assert api.get_suppressed_destination(EmailAddress=emails[0])['SuppressedDestination']['Reason'] == 'COMPLAINT'
    body = '\n'.join(emails) if data_format == 'CSV' else '\n'.join(
        json.dumps({'emailAddress': email}) for email in emails)
    destination = {'SuppressionListDestination': {'SuppressionListImportAction': 'DELETE'}}
    job = create_job(api, s3, 'suppression-delete', body, data_format, destination)
    assert job['ProcessedRecordsCount'] == 2 and job['FailedRecordsCount'] == 0
    for email in emails:
        error('NotFoundException', api.get_suppressed_destination, EmailAddress=email)


@pytest.mark.parametrize('data_format', ['CSV', 'JSON'])
def test_contact_import_put_and_delete(imports, data_format):
    _, _, api, s3 = imports
    api.create_contact_list(ContactListName='readers', Topics=[topic()])
    api.create_contact(ContactListName='readers', EmailAddress='reader@example.test', UnsubscribeAll=True)
    preferences = [{'topicName': 'news', 'subscriptionStatus': 'OPT_OUT'}]
    attributes = json.dumps({'name': 'Reader, local', 'note': 'quoted "value"'})
    if data_format == 'CSV':
        stream = io.StringIO()
        writer = csv.writer(stream)
        writer.writerow(['emailAddress', 'topicPreferences', 'unsubscribeAll', 'attributesData'])
        writer.writerow(['reader@example.test', json.dumps(preferences), 'false', attributes])
        writer.writerow(['other@example.test', '[]', 'true', '{}'])
        body = stream.getvalue()
    else:
        body = '\n'.join(json.dumps(row) for row in [
            {'emailAddress': 'reader@example.test', 'topicPreferences': preferences,
             'unsubscribeAll': False, 'attributesData': attributes},
            {'emailAddress': 'other@example.test', 'unsubscribeAll': True},
        ])
    destination = {'ContactListDestination': {'ContactListName': 'readers', 'ContactListImportAction': 'PUT'}}
    job = create_job(api, s3, 'contacts-put', body, data_format, destination)
    assert job['ProcessedRecordsCount'] == 2 and job['FailedRecordsCount'] == 0
    contact = api.get_contact(ContactListName='readers', EmailAddress='reader@example.test')
    assert contact['TopicPreferences'] == [preference()]
    assert not contact['UnsubscribeAll']
    assert json.loads(contact['AttributesData']) == json.loads(attributes)
    assert api.get_contact(ContactListName='readers', EmailAddress='other@example.test')['UnsubscribeAll']
    body = 'emailAddress\nreader@example.test\nother@example.test\n' if data_format == 'CSV' else '\n'.join(
        json.dumps({'emailAddress': email}) for email in ['reader@example.test', 'other@example.test'])
    destination['ContactListDestination']['ContactListImportAction'] = 'DELETE'
    job = create_job(api, s3, 'contacts-delete', body, data_format, destination)
    assert job['ProcessedRecordsCount'] == 2 and job['FailedRecordsCount'] == 0
    assert api.list_contacts(ContactListName='readers')['Contacts'] == []


@pytest.mark.parametrize('data_format', ['CSV', 'JSON'])
def test_import_mixed_records_reports_failures_in_local_s3(imports, data_format):
    _, _, api, s3 = imports
    body = 'valid@example.test,BOUNCE\ninvalid-email,BOUNCE\nwrong@example.test,INVALID\n'
    if data_format == 'JSON':
        body = '\n'.join([
            json.dumps({'emailAddress': 'valid@example.test', 'reason': 'BOUNCE'}),
            '{invalid-json',
            json.dumps({'emailAddress': 'wrong@example.test', 'reason': 'INVALID'}),
        ])
    destination = {'SuppressionListDestination': {'SuppressionListImportAction': 'PUT'}}
    job = create_job(api, s3, 'mixed', body, data_format, destination)
    assert job['ProcessedRecordsCount'] == 3
    assert job['FailedRecordsCount'] == 2
    assert api.get_suppressed_destination(EmailAddress='valid@example.test')['SuppressedDestination']['Reason'] == 'BOUNCE'
    error('NotFoundException', api.get_suppressed_destination, EmailAddress='wrong@example.test')
    failure_url = urlparse(job['FailureInfo']['FailedRecordsS3Url'])
    assert failure_url.scheme == 's3'
    failures = s3.get_object(Bucket=failure_url.netloc, Key=failure_url.path.lstrip('/'))['Body'].read().decode()
    assert 'wrong@example.test' in failures
    assert ('invalid-email' if data_format == 'CSV' else 'invalid-json') in failures


def test_import_jobs_filter_pagination_scope_and_restart(imports, emulator):
    process, endpoint, api, s3 = imports
    suppression = {'SuppressionListDestination': {'SuppressionListImportAction': 'PUT'}}
    ids = set()
    for index in range(3):
        ids.add(create_job(api, s3, f'page-{index}', f'person{index}@example.test,BOUNCE\n', 'CSV', suppression)['JobId'])
    api.create_contact_list(ContactListName='readers')
    contact = create_job(api, s3, 'contact', 'emailAddress\nreader@example.test\n', 'CSV',
                         {'ContactListDestination': {'ContactListName': 'readers', 'ContactListImportAction': 'PUT'}})
    first = api.list_import_jobs(ImportDestinationType='SUPPRESSION_LIST', PageSize=1)
    assert len(first['ImportJobs']) == 1
    token = first['NextToken']
    for other in [client(endpoint, 'sesv2', region='eu-west-1'), client(endpoint, 'sesv2', account='222222222222')]:
        assert other.list_import_jobs()['ImportJobs'] == []
        error('NotFoundException', other.get_import_job, JobId=contact['JobId'])
    process.kill()
    process.wait(timeout=10)
    emulator()
    seen = [first['ImportJobs'][0]['JobId']]
    while token:
        page = api.list_import_jobs(ImportDestinationType='SUPPRESSION_LIST', PageSize=1, NextToken=token)
        seen.extend(job['JobId'] for job in page['ImportJobs'])
        token = page.get('NextToken')
    assert len(seen) == 3 and set(seen) == ids
    restored = api.get_import_job(JobId=contact['JobId'])
    assert {key: value for key, value in restored.items() if key != 'ResponseMetadata'} == {
        key: value for key, value in contact.items() if key != 'ResponseMetadata'}
    contacts = api.list_import_jobs(ImportDestinationType='CONTACT_LIST')['ImportJobs']
    assert [job['JobId'] for job in contacts] == [contact['JobId']]
    assert all(job['JobStatus'] == 'COMPLETED' for job in contacts)
    assert len(api.list_import_jobs()['ImportJobs']) == 4
    error('NotFoundException', api.get_import_job, JobId='missing')
    error('BadRequestException', api.list_import_jobs, NextToken='invalid')


def test_failed_sources_and_request_validation(imports, emulator):
    process, _, api, s3 = imports
    source = dict(S3Url='s3://local-ses-imports/missing', DataFormat='CSV')
    suppression = {'SuppressionListDestination': {'SuppressionListImportAction': 'PUT'}}
    contact = {'ContactListDestination': {'ContactListName': 'readers', 'ContactListImportAction': 'PUT'}}
    api.create_contact_list(ContactListName='readers')
    for bad in [{}, {**contact, **suppression}, {'SuppressionListDestination': {'SuppressionListImportAction': 'BAD'}}]:
        error('BadRequestException', api.create_import_job, ImportDestination=bad, ImportDataSource=source)
    for bad in [dict(source, DataFormat='OTHER'), dict(source, S3Url='invalid')]:
        error('BadRequestException', api.create_import_job, ImportDestination=suppression, ImportDataSource=bad)
    assert api.list_import_jobs()['ImportJobs'] == []
    missing = api.create_import_job(ImportDestination=suppression, ImportDataSource=source)['JobId']
    s3.put_object(Bucket='local-ses-imports', Key='invalid', Body=b'name,emailAddress,emailAddress\nA,a@example.test,b@example.test\n')
    source['S3Url'] = 's3://local-ses-imports/invalid'
    malformed = api.create_import_job(ImportDestination=contact, ImportDataSource=source)['JobId']
    process.terminate()
    process.wait(timeout=10)
    emulator()
    for job_id in [missing, malformed]:
        job = api.get_import_job(JobId=job_id)
        assert job['JobStatus'] == 'FAILED'
        assert job['FailureInfo']['ErrorMessage']
        assert job['ProcessedRecordsCount'] == job['FailedRecordsCount'] == 0
    assert api.list_contacts(ContactListName='readers')['Contacts'] == []


def test_suppression_import_changes_local_delivery(imports):
    from test_ses import inbox
    from test_ses_tenants import send

    _, endpoint, api, s3 = imports
    api.create_email_identity(EmailIdentity='sender@example.test')
    api.put_account_suppression_attributes(SuppressedReasons=['BOUNCE'])
    address = 'recipient@example.test'
    for action, body in [('PUT', address + ',BOUNCE'), ('DELETE', address)]:
        job = create_job(api, s3, 'delivery', body, 'CSV',
                         {'SuppressionListDestination': {'SuppressionListImportAction': action}})
        assert job['FailedRecordsCount'] == 0
        result = send(api)
        message = next(m for m in inbox(endpoint) if m['Id'] == result['MessageId'])
        assert message['AcceptedRecipients'] == ([] if action == 'PUT' else [address])
        if action == 'PUT':
            assert message['SuppressedRecipients'] == [{'EmailAddress': address, 'Reason': 'BOUNCE'}]
