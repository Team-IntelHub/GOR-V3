"""Public, finite streaming audit capture. Two sessions maximum; no orders/DB."""
import argparse
import asyncio
from contextlib import suppress
from hashlib import sha256
from pathlib import Path
from websockets.asyncio.client import connect
from gor.collectors.binance_spot import fetch, BASE_URL, ENDPOINTS, endpoints
from gor.core.instruments import instrument, stream_url, symbol_from_url, stream_version
from gor.collectors.binance_stream import (Book, StreamError, receipt, replay, decode_frame,
    WS_URL, VERSION, MAX_FRAME_BYTES, MAX_MESSAGES, MAX_TOTAL_BYTES)
from gor.core.canonical import canonical_json
from gor.core.clock import SystemClock

RECEIVE_TIMEOUT = 3
SESSION_TIMEOUT = 15

class FixedConnect(connect):
    def process_redirect(self,exc): return exc

def _connect(symbol='BTCUSDT'):
    return FixedConnect(stream_url(symbol),proxy=None,compression=None,ping_interval=None,
                        open_timeout=5,close_timeout=1,max_size=MAX_FRAME_BYTES,max_queue=16,
                        user_agent_header='gor-binance-stream/0.1 (public read-only)')

async def _session(session, *, clock, target_updates):
    symbol=symbol_from_url(session['url'])
    snapshot_task=recv_task=None
    book=None
    total=0
    async def receive(ws):
        data=await asyncio.wait_for(ws.recv(decode=False),RECEIVE_TIMEOUT)
        return receipt(data,clock.now())
    try:
        async with asyncio.timeout(SESSION_TIMEOUT):
            async with _connect(symbol) as ws:
                first=await receive(ws)
                session['frames'].append(first)
                total=len(first['body_b64'])*3//4
                decode_frame(first,symbol)
                snapshot_task=asyncio.create_task(asyncio.to_thread(fetch,'orderbook',symbol,clock))
                recv_task=asyncio.create_task(receive(ws))
                while not snapshot_task.done():
                    done,_=await asyncio.wait([snapshot_task,recv_task],return_when=asyncio.FIRST_COMPLETED)
                    if recv_task in done:
                        item=recv_task.result();session['frames'].append(item);total+=len(item['body_b64'])*3//4
                        if len(session['frames'])>=MAX_MESSAGES or total>MAX_TOTAL_BYTES:raise StreamError('BUFFER_LIMIT')
                        recv_task=asyncio.create_task(receive(ws))
                res=snapshot_task.result()
                if not res.ok_transport or res.error or res.request_url!=BASE_URL+endpoints(symbol)['orderbook'] or res.http_status!=200:
                    raise StreamError('SNAPSHOT_HTTP_OR_TRANSPORT_ERROR:'+str(res.http_status)+':'+str(res.error))
                snap=receipt(res.body,res.received_at)
                if snap['sha256']!=res.sha256_at_receipt:raise StreamError('SNAPSHOT_HASH')
                snap.update(requested_at=res.requested_at,http_status=res.http_status)
                if symbol!='BTCUSDT':snap['request_url']=res.request_url
                session['snapshot']=snap;total+=len(res.body)
                book=Book(res.body,res.received_at,symbol)
                if book.update_id<decode_frame(first,symbol)['U']:raise StreamError('SNAPSHOT_TOO_OLD')
                applied=0
                for item in session['frames']:applied+=book.apply(item,clock.now())
                while applied<target_updates:
                    item=await recv_task;session['frames'].append(item);total+=len(item['body_b64'])*3//4
                    if len(session['frames'])>MAX_MESSAGES or total>MAX_TOTAL_BYTES:raise StreamError('BUFFER_LIMIT')
                    applied+=book.apply(item,clock.now())
                    recv_task=asyncio.create_task(receive(ws)) if applied<target_updates else None
                session['processed_at']=clock.now();session['status']='SYNCED'
                session['book']=book.view(session['processed_at']);session['applied_updates']=applied
                # The same original bytes must reproduce the exact published depth/time.
                if canonical_json(replay(session))!=canonical_json(session['book']):raise StreamError('REPLAY_MISMATCH')
    finally:
        if recv_task:
            recv_task.cancel()
            with suppress(asyncio.CancelledError,Exception):await recv_task
        # to_thread owns a subprocess with a 10s total deadline. Join it even on
        # cancellation; it cannot silently keep collecting after this returns.
        cancelled=asyncio.current_task().cancelling()>0
        if snapshot_task:
            while not snapshot_task.done():
                try:await asyncio.shield(snapshot_task)
                except asyncio.CancelledError:cancelled=True
                except Exception:break
            # Consume a completed worker's exception, including when the loop
            # never awaited it. Repeated caller cancellation cannot orphan it.
            if not snapshot_task.cancelled():
                with suppress(Exception):snapshot_task.result()
        if book:book.invalidate()
        if cancelled:raise asyncio.CancelledError

async def capture(folder, *, clock, target_updates=20, symbol='BTCUSDT'):
    instrument(symbol)
    if type(target_updates) is not int or not 1<=target_updates<=100:raise ValueError('target_updates must be 1..100')
    folder.mkdir(parents=True,exist_ok=False)
    report=dict(contract='gor-binance-stream-capture-v1',version=stream_version(symbol),started_at=clock.now(),
                collection_status='BLOCKED',current_feed='CLOSED',orders_sent=0,account_kyc='UNKNOWN',
                fees='NOT_FETCHED',paper_execution='NOT_RUN',sessions=[])
    try:
        for attempt in range(2):
            session=dict(contract='gor-binance-stream-session-v1',url=stream_url(symbol),status='INITIALIZING',
                         snapshot=None,frames=[],book=None,attempt=attempt,processed_at=None)
            report['sessions'].append(session)
            try:
                await _session(session,clock=clock,target_updates=target_updates)
            except asyncio.CancelledError:
                session.update(status='INVALIDATED',book=None,error='CancelledError')
                raise
            except Exception as exc:
                session.update(status='INVALIDATED',book=None,error=type(exc).__name__+':'+str(exc))
            finally:
                session['closed_at']=clock.now()
                (folder/f'session-{attempt}.json').write_text(canonical_json(session)+'\n')
            if session['status']=='SYNCED':
                report['collection_status']='PASS';break
    finally:
        report['finished_at']=clock.now()
        report['report_sha256']=sha256(canonical_json(report).encode()).hexdigest()
        (folder/'report.json').write_text(canonical_json(report)+'\n')
    return report

def main():
    ap=argparse.ArgumentParser(description=__doc__);ap.add_argument('--out',type=Path,required=True)
    ap.add_argument('--symbol',default='BTCUSDT',choices=('BTCUSDT','RLCUSDT'))
    args=ap.parse_args();report=asyncio.run(capture(args.out,clock=SystemClock(),symbol=args.symbol))
    print(canonical_json({k:report[k] for k in ('collection_status','current_feed','orders_sent','report_sha256')}))
    return 0 if report['collection_status']=='PASS' else 2

if __name__=='__main__':raise SystemExit(main())
