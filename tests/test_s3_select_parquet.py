"""Native loopback S3 Select coverage with independently written Parquet inputs."""
import bz2
import gzip
import json

import pytest
from botocore.exceptions import ClientError

from test_s3_select import s3_select, select


@pytest.fixture
def parquet(tmp_path):
    duckdb = pytest.importorskip('duckdb', reason='Install duckdb to write Parquet inputs')
    path = tmp_path / 'input.parquet'
    with duckdb.connect() as connection:
        def write(query, compression='SNAPPY'):
            connection.execute(
                f"COPY ({query}) TO '{path}' (FORMAT PARQUET, COMPRESSION {compression})"
            )
            body = path.read_bytes()
            processed = connection.execute(
                'SELECT SUM(total_uncompressed_size) FROM parquet_metadata(?)', [str(path)]
            ).fetchone()[0] or 0
            path.unlink()
            return body, processed
        yield write


@pytest.mark.parametrize('compression', ['UNCOMPRESSED', 'SNAPPY', 'GZIP'])
def test_parquet_types_filter_aggregate_and_progress(s3_select, parquet, compression):
    body, processed = parquet("""
        SELECT * FROM (VALUES
            ('alice', 12::BIGINT, 1.5::DOUBLE, true),
            ('bob', 8, 2.25, false),
            ('carol', NULL, NULL, NULL)
        ) AS source(name, amount, ratio, active)
    """, compression)
    s3_select.put_object(Bucket='select-local', Key='data', Body=body)
    records, events, stats = select(s3_select, input={'Parquet': {}}, RequestProgress={'Enabled': True})
    assert [json.loads(row) for row in records.splitlines()] == [
        {'name': 'alice', 'amount': 12, 'ratio': 1.5, 'active': True},
        {'name': 'bob', 'amount': 8, 'ratio': 2.25, 'active': False},
        {'name': 'carol', 'amount': None, 'ratio': None, 'active': None},
    ]
    assert stats['BytesScanned'] == len(body)
    assert stats['BytesProcessed'] == processed
    assert [event['Progress']['Details'] for event in events if 'Progress' in event] == [stats]
    records, _, _ = select(s3_select,
        'SELECT s.name, s.amount FROM S3Object s WHERE s.amount >= 10', input={'Parquet': {}})
    assert json.loads(records) == {'name': 'alice', 'amount': 12}
    records, _, _ = select(s3_select,
        'SELECT COUNT(*) AS count, SUM(amount) AS total FROM S3Object', input={'Parquet': {}})
    assert json.loads(records) == {'count': 3, 'total': 20}
    records, _, _ = select(s3_select, 'SELECT name, amount FROM S3Object',
        input={'Parquet': {}, 'CompressionType': 'NONE'}, output={'CSV': {}})
    assert records == b'alice,12\nbob,8\ncarol,\n'


def test_empty_parquet_and_no_matches(s3_select, parquet):
    body, _ = parquet('SELECT 1::BIGINT AS amount WHERE false')
    s3_select.put_object(Bucket='select-local', Key='data', Body=body)
    records, _, _ = select(s3_select, 'SELECT COUNT(*) AS count FROM S3Object', input={'Parquet': {}})
    assert json.loads(records) == {'count': 0}
    records, _, _ = select(s3_select, 'SELECT amount FROM S3Object', input={'Parquet': {}})
    assert records == b''
    body, _ = parquet('SELECT 1::BIGINT AS amount')
    s3_select.put_object(Bucket='select-local', Key='data', Body=body)
    records, _, _ = select(s3_select, 'SELECT amount FROM S3Object WHERE amount > 1', input={'Parquet': {}})
    assert records == b''


@pytest.mark.parametrize('body', [b'not parquet', b'PAR1', b'PAR1broken footerPAR1'])
def test_corrupt_parquet(s3_select, body):
    s3_select.put_object(Bucket='select-local', Key='data', Body=body)
    with pytest.raises(ClientError) as caught:
        select(s3_select, input={'Parquet': {}})
    assert caught.value.response['Error']['Code'] == 'ParquetParsingError'


@pytest.mark.parametrize('compression,compress', [('GZIP', gzip.compress), ('BZIP2', bz2.compress)])
def test_parquet_rejects_whole_object_compression(s3_select, parquet, compression, compress):
    body, _ = parquet('SELECT 1 AS amount')
    s3_select.put_object(Bucket='select-local', Key='data', Body=compress(body))
    with pytest.raises(ClientError) as caught:
        select(s3_select, input={'Parquet': {}, 'CompressionType': compression})
    assert caught.value.response['Error']['Code'] == 'InvalidRequest'


def test_parquet_rejects_zstd(s3_select, parquet):
    body, _ = parquet('SELECT 1 AS amount', 'ZSTD')
    s3_select.put_object(Bucket='select-local', Key='data', Body=body)
    with pytest.raises(ClientError) as caught:
        select(s3_select, input={'Parquet': {}})
    assert caught.value.response['Error']['Code'] == 'ParquetParsingError'


@pytest.mark.parametrize('query', [
    'SELECT i AS amount FROM range(100001) t(i)',
    'SELECT ' + ', '.join(f'{i} AS field{i}' for i in range(1001)),
])
def test_parquet_local_limits(s3_select, parquet, query):
    body, _ = parquet(query)
    s3_select.put_object(Bucket='select-local', Key='data', Body=body)
    with pytest.raises(ClientError) as caught:
        select(s3_select, input={'Parquet': {}})
    assert caught.value.response['Error']['Code'] == 'NotImplemented'


def test_parquet_scan_range_selects_row_group_starts(s3_select, tmp_path):
    duckdb = pytest.importorskip('duckdb', reason='Install duckdb to write Parquet inputs')
    path = tmp_path / 'groups.parquet'
    with duckdb.connect() as connection:
        connection.execute('SET threads = 1')
        connection.execute(f"""
            COPY (SELECT i::BIGINT AS amount FROM range(6144) t(i))
            TO '{path}' (FORMAT PARQUET, COMPRESSION SNAPPY, ROW_GROUP_SIZE 2048)
        """)
        groups = connection.execute('''
            SELECT row_group_id, row_group_num_rows,
                   MIN(COALESCE(NULLIF(dictionary_page_offset, 0), data_page_offset)) AS start
            FROM parquet_metadata(?)
            GROUP BY row_group_id, row_group_num_rows ORDER BY row_group_id
        ''', [str(path)]).fetchall()
    body = path.read_bytes()
    assert len(groups) == 3
    s3_select.put_object(Bucket='select-local', Key='data', Body=body)
    first, second, third = [group[2] for group in groups]
    counts = [group[1] for group in groups]
    for scan, count in [
        ({'Start': first, 'End': first}, counts[0]),
        ({'Start': first + 1, 'End': second - 1}, 0),
        ({'Start': first + 1, 'End': second}, counts[1]),
        ({'Start': second}, counts[1] + counts[2]),
        ({'End': len(body) - third}, counts[2]),
        ({'Start': third + 1}, 0),
    ]:
        records, _, _ = select(s3_select, 'SELECT COUNT(*) AS count FROM S3Object',
            input={'Parquet': {}}, ScanRange=scan)
        assert json.loads(records) == {'count': count}
    records, _, _ = select(s3_select,
        'SELECT MIN(amount) AS minimum, MAX(amount) AS maximum FROM S3Object',
        input={'Parquet': {}}, ScanRange={'Start': second, 'End': second})
    assert json.loads(records) == {'minimum': counts[0], 'maximum': counts[0] + counts[1] - 1}


def test_parquet_repeated_fields_return_last_value_or_null(s3_select, parquet):
    body, _ = parquet('''
        SELECT * FROM (VALUES
            (1, [10, 20, 30]::BIGINT[]),
            (2, []::BIGINT[]),
            (3, [10, NULL]::BIGINT[]),
            (4, NULL::BIGINT[])
        ) AS source(id, items)
    ''')
    s3_select.put_object(Bucket='select-local', Key='data', Body=body)
    records, _, _ = select(s3_select, input={'Parquet': {}})
    assert [json.loads(row) for row in records.splitlines()] == [
        {'id': 1, 'items': 30}, {'id': 2, 'items': None},
        {'id': 3, 'items': None}, {'id': 4, 'items': None},
    ]
