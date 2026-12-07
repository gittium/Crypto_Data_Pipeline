"""
Data quality checks for normalized price records.

Every record is checked against simple rules. Records that break any rule are not
loaded: they are quarantined together with the reasons, so a bad API response can
be inspected later instead of silently polluting the lake or the database.
"""

from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

REQUIRED_FIELDS = (
    'id', 'symbol', 'name', 'current_price_usd', 'market_cap_usd',
    'total_volume_usd', 'last_updated', 'snapshot_ts',
)
NON_NEGATIVE_FIELDS = ('market_cap_usd', 'total_volume_usd', 'circulating_supply')
# CoinGecko refreshes prices every few minutes; older than this means the API served stale data
MAX_STALENESS = timedelta(hours=1)


def parse_utc(value: Any) -> Optional[datetime]:
    """Parse an ISO-8601 timestamp (with or without a zone) into naive UTC; None if it isn't one."""
    if not isinstance(value, str) or not value:
        return None
    try:
        ts = datetime.fromisoformat(value.replace('Z', '+00:00'))
    except ValueError:
        return None
    if ts.tzinfo is not None:
        ts = ts.astimezone(timezone.utc).replace(tzinfo=None)
    return ts


def check_record(record: Dict[str, Any], snapshot_ts: datetime) -> List[str]:
    """Return the rules this record breaks; an empty list means it passes."""
    problems = []

    for field in REQUIRED_FIELDS:
        if record.get(field) in (None, ''):
            problems.append(f"missing {field}")

    price = record.get('current_price_usd')
    if price is not None and price <= 0:
        problems.append(f"current_price_usd must be > 0, got {price}")

    for field in NON_NEGATIVE_FIELDS:
        value = record.get(field)
        if value is not None and value < 0:
            problems.append(f"{field} must be >= 0, got {value}")

    high, low = record.get('high_24h'), record.get('low_24h')
    if high is not None and low is not None and high < low:
        problems.append(f"high_24h ({high}) is below low_24h ({low})")

    if record.get('last_updated'):
        last_updated = parse_utc(record['last_updated'])
        if last_updated is None:
            problems.append(f"last_updated is not a timestamp: {record['last_updated']!r}")
        elif snapshot_ts - last_updated > MAX_STALENESS:
            problems.append(f"stale: last_updated {record['last_updated']} is over {MAX_STALENESS} before the snapshot")

    return problems


def split_valid(
    records: List[Dict[str, Any]], snapshot_ts: datetime
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """
    Split records into (valid, rejected). Each rejected item is
    {'record': <the record>, 'problems': [<reasons>]}.
    """
    valid, rejected = [], []
    seen_symbols = set()

    for record in records:
        problems = check_record(record, snapshot_ts)
        symbol = record.get('symbol')
        if symbol and symbol in seen_symbols:
            problems.append(f"duplicate symbol {symbol} in this batch")
        seen_symbols.add(symbol)

        if problems:
            rejected.append({'record': record, 'problems': problems})
        else:
            valid.append(record)

    return valid, rejected
