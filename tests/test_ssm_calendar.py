"""ChangeCalendar Text documents; see AWS change-calendar-getstate user guide."""

from datetime import datetime

import pytest

from test_launch_templates import error
from test_ssm import client


def calendar(kind, *events):
    return '\r\n'.join([
        'BEGIN:VCALENDAR', 'VERSION:2.0', 'PRODID:-//Calendar tests//EN',
        f'X-CALENDAR-TYPE:{kind}', *events, 'END:VCALENDAR', '',
    ])


def event(uid, start, end, *properties):
    return '\r\n'.join([
        'BEGIN:VEVENT', f'UID:{uid}', 'DTSTAMP:20250101T000000Z',
        f'DTSTART{start}', f'DTEND{end}', *properties, 'END:VEVENT',
    ])


def create(api, name, content):
    api.create_document(Name=name, DocumentType='ChangeCalendar',
                        DocumentFormat='Text', Content=content)


def state(api, names, at, expected, next_time=None):
    result = api.get_calendar_state(CalendarNames=names, AtTime=at)
    assert result['State'] == expected
    assert datetime.fromisoformat(result['AtTime'].replace('Z', '+00:00')) == datetime.fromisoformat(at.replace('Z', '+00:00'))
    if next_time is None:
        assert not result.get('NextTransitionTime')
    else:
        assert datetime.fromisoformat(result['NextTransitionTime'].replace('Z', '+00:00')) == datetime.fromisoformat(next_time.replace('Z', '+00:00'))


@pytest.mark.parametrize('kind,before,during', [
    ('DEFAULT_OPEN', 'OPEN', 'CLOSED'),
    ('DEFAULT_CLOSED', 'CLOSED', 'OPEN'),
])
def test_calendar_default_boundaries_names_and_arn(emulator, kind, before, during):
    _, endpoint, _ = emulator()
    api = client(endpoint, account='123456789012')
    create(api, 'calendar', calendar(kind, event('window', ':20250301T100000Z', ':20250301T120000Z')))
    for name in ['calendar', 'arn:aws:ssm:us-east-1:123456789012:document/calendar']:
        state(api, [name], '2025-03-01T09:00:00Z', before, '2025-03-01T10:00:00Z')
        state(api, [name], '2025-03-01T10:00:00Z', during, '2025-03-01T12:00:00Z')
        state(api, [name], '2025-03-01T12:00:00Z', before)
    state(api, ['calendar'], '2025-03-01T06:00:00-05:00', during, '2025-03-01T12:00:00Z')


def test_calendar_overlapping_and_adjacent_events_do_not_transition(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    create(api, 'overlap', calendar('DEFAULT_OPEN',
        event('first', ':20250301T100000Z', ':20250301T120000Z'),
        event('overlap', ':20250301T110000Z', ':20250301T130000Z'),
        event('adjacent', ':20250301T130000Z', ':20250301T140000Z')))
    for at in ['10:00:00', '11:00:00', '12:00:00', '13:00:00']:
        state(api, ['overlap'], f'2025-03-01T{at}Z', 'CLOSED', '2025-03-01T14:00:00Z')
    state(api, ['overlap'], '2025-03-01T14:00:00Z', 'OPEN')


def test_calendar_multiple_documents_next_actual_combined_transition(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    create(api, 'first', calendar('DEFAULT_OPEN', event('first', ':20250301T100000Z', ':20250301T120000Z')))
    create(api, 'second', calendar('DEFAULT_OPEN', event('second', ':20250301T110000Z', ':20250301T140000Z')))
    state(api, ['first', 'second'], '2025-03-01T09:00:00Z', 'OPEN', '2025-03-01T10:00:00Z')
    state(api, ['first', 'second'], '2025-03-01T10:00:00Z', 'CLOSED', '2025-03-01T14:00:00Z')
    state(api, ['second', 'first'], '2025-03-01T12:00:00Z', 'CLOSED', '2025-03-01T14:00:00Z')
    state(api, ['first', 'second'], '2025-03-01T14:00:00Z', 'OPEN')


def test_calendar_weekly_timezone_dst_and_exdate(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    create(api, 'weekly', calendar('DEFAULT_CLOSED', event('weekly',
        ';TZID=America/New_York:20250302T090000',
        ';TZID=America/New_York:20250302T100000',
        'RRULE:FREQ=WEEKLY;BYDAY=SU;COUNT=4',
        'EXDATE;TZID=America/New_York:20250316T090000')))
    state(api, ['weekly'], '2025-03-02T14:00:00Z', 'OPEN', '2025-03-02T15:00:00Z')
    state(api, ['weekly'], '2025-03-02T15:00:00Z', 'CLOSED', '2025-03-09T13:00:00Z')
    state(api, ['weekly'], '2025-03-09T13:00:00Z', 'OPEN', '2025-03-09T14:00:00Z')
    state(api, ['weekly'], '2025-03-09T14:00:00Z', 'CLOSED', '2025-03-23T13:00:00Z')
    state(api, ['weekly'], '2025-03-16T13:30:00Z', 'CLOSED', '2025-03-23T13:00:00Z')
    state(api, ['weekly'], '2025-03-23T13:00:00Z', 'OPEN', '2025-03-23T14:00:00Z')
    state(api, ['weekly'], '2025-03-23T14:00:00Z', 'CLOSED')


def test_calendar_document_default_version_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    window = event('window', ':20250301T100000Z', ':20250301T120000Z')
    create(api, 'versioned', calendar('DEFAULT_OPEN', window))
    api.update_document(Name='versioned', DocumentFormat='Text', DocumentVersion='$LATEST',
                        Content=calendar('DEFAULT_CLOSED', window))
    state(api, ['versioned'], '2025-03-01T11:00:00Z', 'CLOSED', '2025-03-01T12:00:00Z')
    api.update_document_default_version(Name='versioned', DocumentVersion='2')
    state(api, ['versioned'], '2025-03-01T11:00:00Z', 'OPEN', '2025-03-01T12:00:00Z')
    process.terminate()
    process.wait(timeout=15)
    emulator()
    state(api, ['versioned'], '2025-03-01T11:00:00Z', 'OPEN', '2025-03-01T12:00:00Z')
    api.update_document_default_version(Name='versioned', DocumentVersion='1')
    state(api, ['versioned'], '2025-03-01T11:00:00Z', 'CLOSED', '2025-03-01T12:00:00Z')


def test_calendar_missing_wrong_type_and_scope(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint, account='123456789012')
    content = calendar('DEFAULT_OPEN', event('window', ':20250301T100000Z', ':20250301T120000Z'))
    create(api, 'scoped', content)
    api.create_document(Name='plain', DocumentType='ApplicationConfiguration', DocumentFormat='Text', Content=content)
    error('InvalidDocumentType', api.get_calendar_state, CalendarNames=['plain'], AtTime='2025-03-01T11:00:00Z')
    error('InvalidDocument', api.get_calendar_state, CalendarNames=['missing'], AtTime='2025-03-01T11:00:00Z')
    for other in [client(endpoint, account='111111111111'), client(endpoint, account='123456789012', region='us-west-2')]:
        error('InvalidDocument', other.get_calendar_state, CalendarNames=['scoped'], AtTime='2025-03-01T11:00:00Z')
    for arn in ['arn:aws:ssm:us-west-2:123456789012:document/scoped',
                'arn:aws:ssm:us-east-1:111111111111:document/scoped']:
        error('InvalidDocument', api.get_calendar_state, CalendarNames=[arn], AtTime='2025-03-01T11:00:00Z')


def test_calendar_all_day_uses_local_midnights_across_dst(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    create(api, 'holiday', calendar('DEFAULT_OPEN', 'X-WR-TIMEZONE:America/New_York',
        event('holiday', ';VALUE=DATE:20250309', ';VALUE=DATE:20250310')))
    state(api, ['holiday'], '2025-03-09T05:00:00Z', 'CLOSED', '2025-03-10T04:00:00Z')
    state(api, ['holiday'], '2025-03-10T04:00:00Z', 'OPEN')


def test_calendar_unbounded_daily_and_cancelled_event(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    create(api, 'daily', calendar('DEFAULT_CLOSED',
        event('daily', ':20250101T100000Z', ':20250101T110000Z', 'RRULE:FREQ=DAILY'),
        event('cancelled', ':20250301T120000Z', ':20250301T130000Z', 'STATUS:CANCELLED')))
    state(api, ['daily'], '2025-03-01T12:00:00Z', 'CLOSED', '2025-03-02T10:00:00Z')


def test_calendar_empty_template_and_invalid_content(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    create(api, 'empty', calendar('DEFAULT_OPEN', 'BEGIN:VTODO', 'UID:todo',
        'DTSTAMP:20200320T004207Z', 'SUMMARY:Add events to this calendar.', 'END:VTODO'))
    result = api.get_calendar_state(CalendarNames=['empty'])
    assert result['State'] == 'OPEN' and result['AtTime']
    assert 'NextTransitionTime' not in result
    create(api, 'unknown', calendar('UNKNOWN'))
    error('UnsupportedCalendarException', api.get_calendar_state, CalendarNames=['unknown'])
    error('ValidationException', api.get_calendar_state, CalendarNames=['empty'], AtTime='bad')
