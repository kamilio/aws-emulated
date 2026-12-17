"""SES contact metadata uses synthetic local fixtures; no messages are sent."""
import os
from datetime import datetime

from test_rds import error
from test_ses_tenants import client, start


def topic(name='news', status='OPT_IN'):
    return {'TopicName': name, 'DisplayName': name.title(), 'DefaultSubscriptionStatus': status}


def preference(name='news', status='OPT_OUT'):
    return {'TopicName': name, 'SubscriptionStatus': status}


def test_contact_list_and_contact_lifecycle_restart(emulator):
    process, endpoint, _, api = start(emulator)
    api.create_contact_list(ContactListName='local', Topics=[topic()], Description='fixture', Tags=[{'Key': 'owner', 'Value': 'fixture'}])
    error('AlreadyExistsException', api.create_contact_list, ContactListName='local')
    api.create_contact(ContactListName='local', EmailAddress='one+local@example.test', TopicPreferences=[preference()], AttributesData='{"name":"Fixture"}')
    args = dict(ContactListName='local', EmailAddress='one+local@example.test')
    first = api.get_contact(**args)
    assert isinstance(first['CreatedTimestamp'], datetime)
    assert first['TopicPreferences'] == [preference()]
    assert first['TopicDefaultPreferences'] == [preference(status='OPT_IN')]
    assert not first['UnsubscribeAll']
    error('AlreadyExistsException', api.create_contact, **args)
    api.update_contact(**args, UnsubscribeAll=True, AttributesData='{"name":"Updated"}')
    updated = api.get_contact(**args)
    assert updated['TopicPreferences'] == [] and updated['UnsubscribeAll']
    assert updated['CreatedTimestamp'] == first['CreatedTimestamp']
    assert updated['LastUpdatedTimestamp'] >= first['LastUpdatedTimestamp']
    api.update_contact_list(ContactListName='local', Topics=[topic(status='OPT_OUT')])
    listing = api.get_contact_list(ContactListName='local')
    assert 'Description' not in listing and listing['Tags'] == [{'Key': 'owner', 'Value': 'fixture'}]
    assert api.get_contact(**args)['TopicDefaultPreferences'] == [preference()]
    process.kill()
    process.wait(timeout=10)
    emulator(executable=os.environ.get('AWS_MOCK_SES_BINARY'))
    assert api.get_contact(**args)['AttributesData'] == '{"name":"Updated"}'
    assert api.get_contact(**args)['UnsubscribeAll']
    api.delete_contact(**args)
    error('NotFoundException', api.get_contact, **args)
    error('NotFoundException', api.update_contact, **args)
    api.create_contact(**args)
    api.delete_contact_list(ContactListName='local')
    error('NotFoundException', api.get_contact_list, ContactListName='local')
    error('NotFoundException', api.create_contact, **args)
    api.create_contact_list(ContactListName='local')
    assert api.list_contacts(ContactListName='local')['Contacts'] == []


def test_contacts_filters_pagination_scope_and_defaults(emulator):
    process, endpoint, _, api = start(emulator)
    for name in ['alpha', 'beta']:
        api.create_contact_list(ContactListName=name, Topics=[topic()])
    page = api.list_contact_lists(PageSize=1)
    assert [r['ContactListName'] for r in page['ContactLists']] == ['alpha']
    assert api.list_contact_lists(NextToken=page['NextToken'])['ContactLists'][0]['ContactListName'] == 'beta'
    for email, options in [('a@example.test', {}), ('b@example.test', {'TopicPreferences': [preference()]}), ('c@example.test', {'UnsubscribeAll': True}), ('d@example.test', {'TopicPreferences': [preference(status='OPT_IN')]})]:
        api.create_contact(ContactListName='alpha', EmailAddress=email, **options)
    filtered = {'FilteredStatus': 'OPT_IN', 'TopicFilter': {'TopicName': 'news', 'UseDefaultIfPreferenceUnavailable': True}}
    page = api.list_contacts(ContactListName='alpha', Filter=filtered, PageSize=1)
    assert [r['EmailAddress'] for r in page['Contacts']] == ['a@example.test']
    token = page['NextToken']
    error('BadRequestException', api.list_contacts, ContactListName='alpha', NextToken=token)
    error('BadRequestException', api.list_contacts, ContactListName='beta', Filter=filtered, NextToken=token)
    for other in [client(endpoint, region='eu-west-1'), client(endpoint, account='222222222222')]:
        assert other.list_contact_lists()['ContactLists'] == []
        error('NotFoundException', other.get_contact_list, ContactListName='alpha')
        other.create_contact_list(ContactListName='alpha', Topics=[topic()])
        error('BadRequestException', other.list_contacts, ContactListName='alpha', Filter=filtered, NextToken=token)
    process.kill()
    process.wait(timeout=10)
    emulator(executable=os.environ.get('AWS_MOCK_SES_BINARY'))
    assert [r['EmailAddress'] for r in api.list_contacts(ContactListName='alpha', Filter=filtered, NextToken=token)['Contacts']] == ['d@example.test']
    filtered['TopicFilter']['UseDefaultIfPreferenceUnavailable'] = False
    assert [r['EmailAddress'] for r in api.list_contacts(ContactListName='alpha', Filter=filtered)['Contacts']] == ['d@example.test']
    assert [r['EmailAddress'] for r in api.list_contacts(ContactListName='alpha', Filter={'FilteredStatus': 'OPT_OUT'})['Contacts']] == ['c@example.test']
    error('BadRequestException', api.list_contacts, ContactListName='alpha', NextToken='invalid')
    error('BadRequestException', api.list_contacts, ContactListName='alpha', PageSize=0)


def test_contact_validation_topic_removal_and_tags(emulator):
    _, _, _, api = start(emulator)
    error('BadRequestException', api.create_contact_list, ContactListName='bad', Topics=[topic(), topic()])
    api.create_contact_list(ContactListName='local', Topics=[topic()])
    args = dict(ContactListName='local', EmailAddress='fixture@example.test')
    error('BadRequestException', api.create_contact, **args, TopicPreferences=[preference('missing')])
    error('BadRequestException', api.create_contact, **args, TopicPreferences=[preference(), preference()])
    error('BadRequestException', api.create_contact, **args, AttributesData='invalid json')
    api.create_contact(**args, TopicPreferences=[preference()])
    error('BadRequestException', api.update_contact, **args, TopicPreferences=[preference(status='INVALID')])
    assert api.get_contact(**args)['TopicPreferences'] == [preference()]
    api.update_contact_list(ContactListName='local')
    assert api.get_contact(**args)['TopicPreferences'] == []
    api.update_contact_list(ContactListName='local', Topics=[topic()])
    assert api.get_contact(**args)['TopicPreferences'] == []
    arn = 'arn:aws:ses:us-east-1:000000000000:contact-list/local'
    api.tag_resource(ResourceArn=arn, Tags=[{'Key': 'fixture', 'Value': 'yes'}])
    assert api.list_tags_for_resource(ResourceArn=arn)['Tags'] == [{'Key': 'fixture', 'Value': 'yes'}]
    api.untag_resource(ResourceArn=arn, TagKeys=['fixture'])
    assert api.get_contact_list(ContactListName='local')['Tags'] == []
