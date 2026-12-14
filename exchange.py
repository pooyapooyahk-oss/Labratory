"""Tabdeal connector: READ-ONLY. There is deliberately no code that sends, cancels or transfers."""
import hashlib
import hmac
import time
from urllib.parse import urlencode

import requests

ACCOUNT_URL = 'https://api1.tabdeal.org/r/api/v1/account'


def read_account(api_key, api_secret):
    """Signed GET of balances and permissions. Returns (data, error)."""
    query = urlencode({'timestamp': int(time.time() * 1000)})
    signature = hmac.new(api_secret.encode(), query.encode(), hashlib.sha256).hexdigest()
    try:
        r = requests.get(f'{ACCOUNT_URL}?{query}&signature={signature}',
                         headers={'X-MBX-APIKEY': api_key}, timeout=10)
        data = r.json()
    except (requests.RequestException, ValueError):
        return None, 'connection failed'
    if not r.ok or not isinstance(data, dict) or 'balances' not in data:
        msg = data.get('msg') if isinstance(data, dict) else ''
        return None, f'HTTP {r.status_code} {msg or ""}'[:120]
    return data, ''
