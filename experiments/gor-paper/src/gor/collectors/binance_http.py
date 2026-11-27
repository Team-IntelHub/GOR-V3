"""Disposable network worker; parent enforces the total request deadline.

Only called with a fixed public endpoint key and allowlisted symbol. No input URLs or credentials.
No subprocesses, retries, private API or trading operations here.
"""
import base64
import json
import sys
import urllib.error
import urllib.request
from gor.collectors.binance_spot import ENDPOINTS, BASE_URL, MAX_BYTES, TIMEOUT_S, SAFE_HEADERS, NoRedirect, endpoints


def main():
    endpoint=sys.argv[1]
    symbol=sys.argv[2] if len(sys.argv)>2 else 'BTCUSDT'
    scoped=endpoints(symbol)
    if endpoint not in ENDPOINTS:
        raise ValueError('OUT_OF_SCOPE')
    status=None;headers={};body=b'';error=None
    req=urllib.request.Request(BASE_URL+scoped[endpoint],method='GET',headers={
        'User-Agent':'gor-binance/0.1 (read-only public data)',
        'Accept':'application/json','Accept-Encoding':'identity'})
    try:
        try:
            response=urllib.request.build_opener(NoRedirect()).open(req,timeout=TIMEOUT_S)
        except urllib.error.HTTPError as exc:
            response=exc
        with response:
            status=response.status
            headers={k.lower():str(v) for k,v in response.headers.items()
                     if k.lower() in SAFE_HEADERS or k.lower().startswith('x-mbx-used-weight')}
            body=response.read(MAX_BYTES+1)
    except Exception as exc:
        error=type(exc).__name__
    print(json.dumps(dict(status=status,headers=headers,body=base64.b64encode(body).decode(),error=error)))

if __name__=='__main__':main()
