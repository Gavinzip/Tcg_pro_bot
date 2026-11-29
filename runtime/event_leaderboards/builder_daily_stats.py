"""Read-only, bounded aggregate reporting; never constructs a writing store."""
from __future__ import annotations

from contextlib import closing
from datetime import datetime, timedelta, timezone
import hmac
import json
import os
from pathlib import Path
import re
import sqlite3
import threading
import time

from .config import builder_code, timestamp, iso_time, DEFAULT_DB_PATH

MAX_SAFE = 2**53 - 1
TAIPEI = timezone(timedelta(hours=8))


class ReportUnavailable(ValueError):
    pass


class InvalidReportQuery(ValueError):
    pass


def safe_add(left, right):
    if type(right) is not int or right < 0 or left + right > MAX_SAFE:
        raise ReportUnavailable('invalid or unsafe draw count')
    return left + right


def aggregate(rows, *, definition, metadata, builder, activity_start, activity_end):
    groups, transactions = {}, set()
    start = timestamp(definition['start_ts'])
    end = definition.get('end_ts')
    through = timestamp(metadata['data_through_at'])
    for row in rows:
        if (row.get('builder') != builder or row['timestamp'] < start
                or (end is not None and row['timestamp'] >= end)
                or row['timestamp'] > through or row['block_number'] > metadata['through_block']
                or row['pack_contract'] not in definition['contracts']):
            continue
        amount_text = row.get('paid_amount_raw')
        if not isinstance(amount_text, str) or not re.fullmatch(r'0|[1-9][0-9]{0,77}', amount_text):
            raise ReportUnavailable('invalid payment amount')
        amount = int(amount_text)
        if amount <= 0 or amount >= 2**256:
            raise ReportUnavailable('invalid payment amount')
        count = row['draw_count']
        safe_add(0, count)
        if count == 0:
            continue
        day = datetime.fromtimestamp(row['timestamp'], TAIPEI).date().isoformat()
        pack = row.get('pack_id')
        pack = None if pack in (None, 'None') else str(pack).lower()
        key = (day, pack)
        group = groups.setdefault(key, {'date': day, 'packId': pack,
            'sourceDraws': 0, 'activityDraws': 0, '_sourcePaid': 0, '_activityPaid': 0, '_tx': set(), '_activityTx': set()})
        group['sourceDraws'] = safe_add(group['sourceDraws'], count)
        group['_sourcePaid'] += amount
        group['_tx'].add(row['tx_hash'])
        transactions.add(row['tx_hash'])
        if row['timestamp'] >= activity_start and (activity_end is None or row['timestamp'] < activity_end):
            group['activityDraws'] = safe_add(group['activityDraws'], count)
            group['_activityPaid'] += amount
            group['_activityTx'].add(row['tx_hash'])
    result = []
    source_total = activity_total = source_paid = activity_paid = 0
    for key in sorted(groups, key=lambda key: (key[0], key[1] or '')):
        group = groups[key]
        group['transactions'] = len(group.pop('_tx'))
        group['activityTransactions'] = len(group.pop('_activityTx'))
        group['sourcePaidAmountRaw'] = str(group.pop('_sourcePaid'))
        group['activityPaidAmountRaw'] = str(group.pop('_activityPaid'))
        source_paid += int(group['sourcePaidAmountRaw'])
        activity_paid += int(group['activityPaidAmountRaw'])
        source_total = safe_add(source_total, group['sourceDraws'])
        activity_total = safe_add(activity_total, group['activityDraws'])
        result.append(group)
    return result, {'sourceDraws': source_total, 'activityDraws': activity_total,
                    'transactions': len(transactions), 'sourcePaidAmountRaw': str(source_paid),
                    'activityPaidAmountRaw': str(activity_paid)}


def read_report(db_path, event_id, builder, activity_start_at, activity_end_at=None):
    """Pin event revision, insertion watermark and health in one SQLite read transaction."""
    try:
        builder = builder_code(builder)
        start = timestamp(activity_start_at)
        end = timestamp(activity_end_at) if activity_end_at is not None else None
    except (ValueError, TypeError, OverflowError) as exc:
        raise InvalidReportQuery('invalid activity range or builder') from exc
    if start < 0 or (end is not None and end <= start):
        raise InvalidReportQuery('invalid activity range')
    uri = Path(db_path).resolve().as_uri() + '?mode=ro'
    with closing(sqlite3.connect(uri, uri=True, timeout=3)) as db:
        db.row_factory = sqlite3.Row
        db.execute('PRAGMA query_only=ON')
        db.execute('BEGIN')
        current = db.execute('SELECT d.definition,c.revision FROM event_current c JOIN event_definitions d '
            'ON d.event_id=c.event_id AND d.revision=c.revision WHERE c.event_id=?', (event_id,)).fetchone()
        if current is None:
            raise ReportUnavailable('event unavailable')
        definition = json.loads(current['definition'])
        if definition.get('chain_id') != 56 or definition.get('token_decimals') != 18:
            raise ReportUnavailable('unsupported payment units')
        if definition.get('builder') != builder:
            raise InvalidReportQuery('builder outside indexed scope')
        if start < definition['start_ts']:
            raise InvalidReportQuery('activity precedes indexed history')
        snapshot = db.execute('SELECT metadata FROM snapshots WHERE event_id=? AND revision=? '
            'ORDER BY created_seq DESC LIMIT 1', (event_id, current['revision'])).fetchone()
        if snapshot is None:
            raise ReportUnavailable('complete snapshot unavailable')
        metadata = json.loads(snapshot['metadata'])
        storage = metadata.get('checkout_evidence_storage')
        if storage in ('ledger_range_v1', 'ledger_range_v2'):
            cutoff = metadata.get('ledger_insertion_watermark')
            if storage == 'ledger_range_v1':
                record = db.execute('SELECT insertion_id FROM snapshot_ledger_watermarks WHERE snapshot_id=?',
                                    (metadata['snapshot_id'],)).fetchone()
                cutoff = record[0] if record else None
            if type(cutoff) is not int or cutoff < 0:
                raise ReportUnavailable('frozen watermark unavailable')
            raw = db.execute('SELECT l.payload FROM ledger l JOIN ledger_insertions i ON '
                'i.event_id=l.event_id AND i.revision=l.revision AND i.chain_id=l.chain_id '
                'AND i.tx_hash=l.tx_hash AND i.log_index=l.log_index '
                'WHERE l.event_id=? AND l.revision=? AND l.chain_id=? AND i.insertion_id<=?',
                (event_id, current['revision'], definition['chain_id'], cutoff))
        elif storage is None and metadata.get('checkout_evidence_supported'):
            raw = db.execute('SELECT payload FROM snapshot_checkout_rows WHERE snapshot_id=?',
                             (metadata['snapshot_id'],))
        else:
            raise ReportUnavailable('unsupported frozen evidence')
        rows, totals = aggregate((json.loads(row[0]) for row in raw), definition=definition,
            metadata=metadata, builder=builder, activity_start=start, activity_end=end)
        health = db.execute('SELECT last_error FROM event_state WHERE event_id=? AND revision=?',
                            (event_id, current['revision'])).fetchone()
        return {'eventId': event_id, 'builder': builder, 'revision': current['revision'],
            'sourceStartAt': iso_time(definition['start_ts']),
            'sourceEndAt': iso_time(definition['end_ts']) if definition.get('end_ts') is not None else None,
            'activityStartAt': iso_time(start), 'activityEndAt': iso_time(end) if end is not None else None,
            'dataThroughAt': metadata['data_through_at'], 'generatedAt': metadata['generated_at'],
            'snapshotId': metadata['snapshot_id'], 'throughBlock': metadata['through_block'],
            'timezone': 'Asia/Taipei', 'currency': 'USDT', 'tokenDecimals': 18, 'sourceWarning': bool(health and health['last_error']),
            'totals': totals, 'rows': rows}


class BuilderDailyStatsHTTP:
    """Dedicated bearer scope; two concurrent reads and at most 30 reads/minute."""
    def __init__(self):
        self._gate = threading.BoundedSemaphore(2)
        self._lock = threading.Lock()
        self._requests = []

    def dispatch(self, path, query, authorization):
        match = re.fullmatch(r'/v1/leaderboards/([A-Za-z0-9_-]{1,100})/builder-daily-stats', path)
        if not match:
            return None
        expected = os.getenv('EVENT_BUILDER_STATS_REPORT_TOKEN', '').strip()
        supplied = authorization.removeprefix('Bearer ') if authorization.startswith('Bearer ') else ''
        if not expected or not hmac.compare_digest(supplied.encode('utf-8'), expected.encode('utf-8')):
            return 401, {'error': 'unauthorized'}
        if match[1] != os.getenv('EVENT_BUILDER_STATS_EVENT_ID', 'bnb-renaiss-2026'):
            return 404, {'error': 'not_found'}
        if (set(query) - {'builder', 'activity_start_at', 'activity_end_at'}
                or any(len(values) != 1 for values in query.values())
                or not all(query.get(key, [''])[0] for key in ('builder', 'activity_start_at'))):
            return 400, {'error': 'invalid_query'}
        with self._lock:
            now = time.monotonic()
            self._requests = [when for when in self._requests if when > now - 60]
            if len(self._requests) >= 30:
                return 429, {'error': 'report_rate_limited', 'retryAfterSeconds': 60}
            self._requests.append(now)
        if not self._gate.acquire(blocking=False):
            return 429, {'error': 'report_busy', 'retryAfterSeconds': 5}
        try:
            report = read_report(os.getenv('EVENT_LEADERBOARD_DB_PATH') or DEFAULT_DB_PATH, match[1],
                query['builder'][0], query['activity_start_at'][0], (query.get('activity_end_at') or [None])[0])
            return 200, report
        except ReportUnavailable:
            return 503, {'error': 'report_unavailable'}
        except InvalidReportQuery:
            return 400, {'error': 'invalid_query'}
        except (sqlite3.Error, KeyError, TypeError, OverflowError, ValueError):
            return 503, {'error': 'report_unavailable'}
        finally:
            self._gate.release()
