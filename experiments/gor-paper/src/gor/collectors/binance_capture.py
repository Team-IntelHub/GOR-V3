"""One bounded audit capture; no scheduler, DB credentials or exchange orders."""
import argparse
import hashlib
import json
from pathlib import Path
from gor.collectors.binance_spot import fetch, parse, ENDPOINTS, COLLECTOR_VERSION, PARSER_VERSION
from gor.core.canonical import canonical_json
from gor.core.clock import ClockError
from gor.core.clock import SystemClock
from gor.core.ids import deterministic_id
from gor.normalization.binance_spot import normalize


def capture(folder: Path, *, clock) -> dict:
    folder.mkdir(parents=True,exist_ok=False)
    report={'contract':'gor-binance-rest-capture-v1','collector_version':COLLECTOR_VERSION,
            'parser_version':PARSER_VERSION,'started_at':clock.now(),'collection_status':'PASS',
            'paper_execution':'BLOCKED_SOURCE_TIME_UNAVAILABLE','orders_sent':0,
            'account_kyc':'UNKNOWN','fees':'NOT_FETCHED','observations':[],'normalized':[]}
    symbol='BTCUSDT'
    iid=deterministic_id('instrument',{'venue':'binance','symbol':symbol,'type':'spot'})
    instrument=dict(instrument_id=iid,venue='binance',symbol=symbol,instrument_type='spot',base_asset='BTC',quote_asset='USDT')
    for endpoint in ENDPOINTS:
        res=fetch(endpoint,symbol,clock)
        o=dict(endpoint=endpoint,url=res.request_url,requested_at=res.requested_at,received_at=res.received_at,
               latency_ms=str(res.latency_ms),http_status=res.http_status,headers=res.headers,
               error=res.error,body_file=None,body_sha256=res.sha256_at_receipt)
        report['observations'].append(o)
        if not res.ok_transport or res.error:
            report['collection_status']='BLOCKED';break
        name=endpoint+'.body';(folder/name).write_bytes(res.body);o['body_file']=name
        parsed=parse(endpoint,symbol,res.http_status,res.body)
        o.update(parse_status=parsed.status,reason_codes=parsed.reason_codes,source_response_at=parsed.source_response_at)
        if parsed.status=='INVALID':
            report['collection_status']='BLOCKED' if res.http_status in (403,407,418,429,451) else 'FAIL'
            break
        for item in parsed.events:
            event_id=deterministic_id('raw_event',{'provider':'binance','kind':item.event_kind,'instrument':iid,'content_sha256':item.content_sha256})
            event=dict(event_id=event_id,provider='binance',market_type='spot',symbol=symbol,
                       instrument_id=iid,source_event_at=None,received_at=res.received_at,available_at=clock.now(),
                       event_kind=item.event_kind,payload=item.content,content_sha256=item.content_sha256)
            try:
                n=normalize(event,instrument,source_response_at=parsed.source_response_at,processed_at=clock.now())
            except (ValueError,KeyError,TypeError,ArithmeticError,ClockError) as exc:
                o.update(reason_codes=['NORMALIZATION_FAILED'],normalization_error=type(exc).__name__)
                report['collection_status']='FAIL'
                break
            report['normalized'].append(dict(table=n.table,record=n.record,raw_event=event,observation_file=name))
        if report['collection_status']!='PASS':
            break
    report['finished_at']=clock.now()
    report['report_sha256']=hashlib.sha256(canonical_json(report).encode()).hexdigest()
    (folder/'report.json').write_text(canonical_json(report)+'\n')
    return report


def main():
    ap=argparse.ArgumentParser(description=__doc__);ap.add_argument('--out',type=Path,required=True)
    args=ap.parse_args();report=capture(args.out,clock=SystemClock())
    print(canonical_json({k:report[k] for k in ('collection_status','paper_execution','orders_sent','report_sha256')}))
    return 0 if report['collection_status']=='PASS' else 2

if __name__=='__main__':raise SystemExit(main())
