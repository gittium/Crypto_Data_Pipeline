import json
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
# Airflow puts the dags folder on sys.path; do the same so `from utils import ...` works in tests
sys.path.insert(0, str(REPO_ROOT / 'dags'))
sys.path.insert(0, str(REPO_ROOT / 'stream_consumer'))

FIXTURES = Path(__file__).resolve().parent / 'fixtures'


@pytest.fixture
def markets_response():
    """A real CoinGecko /coins/markets response for bitcoin, ethereum and cardano."""
    return json.loads((FIXTURES / 'coingecko_markets.json').read_text())
