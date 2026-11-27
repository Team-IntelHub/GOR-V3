import asyncio
from copy import deepcopy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from gor.collectors.binance_stream_capture import capture, FixedConnect
from gor.collectors.binance_stream import WS_URL, body_bytes, StreamError
from gor.collectors.bybit_spot import HttpResult
from gor.collectors.binance_spot import BASE_URL, ENDPOINTS
from gor.core.clock import SimulationClock
from tests.test_binance_stream import AT, SNAP, raw, frame
import hashlib

def snapshot(*args):
    body=raw(SNAP)
    return HttpResult('orderbook',BASE_URL+ENDPOINTS['orderbook'],AT,AT,1,200,{},body,hashlib.sha256(body).hexdigest())
class Socket:
    def __init__(self,items):self.items=iter(items);self.closed=False
    async def __aenter__(self):return self
    async def __aexit__(self,*args):self.closed=True
    async def recv(self,**kwargs):
        await asyncio.sleep(0)
        item=next(self.items,None)
        if isinstance(item,Exception):raise item
        if item is None:await asyncio.sleep(2);raise TimeoutError('silence')
        return body_bytes(item)

class CaptureTests(unittest.IsolatedAsyncioTestCase):
    async def run_capture(self,sockets):
        with tempfile.TemporaryDirectory() as d:
            with patch('gor.collectors.binance_stream_capture._connect',side_effect=sockets),patch('gor.collectors.binance_stream_capture.fetch',side_effect=snapshot):
                report=await capture(Path(d)/'out',clock=SimulationClock(AT),target_updates=2)
            stored=json.loads((Path(d)/'out/report.json').read_text())
            self.assertEqual(stored['report_sha256'],report['report_sha256'])
            return report
    async def test_real_capture_loop_buffers_and_closes(self):
        s=Socket([frame(U=99,u=100),frame(),frame(U=103,u=103)])
        r=await self.run_capture([s]);self.assertEqual(r['collection_status'],'PASS');self.assertEqual(r['orders_sent'],0);self.assertTrue(s.closed)
        self.assertEqual(r['sessions'][0]['book']['update_id'],103);self.assertEqual(r['current_feed'],'CLOSED')
    async def test_gap_reconnects_with_new_snapshot_no_old_book(self):
        a=Socket([frame(U=99,u=100),frame(U=105,u=105)]);b=Socket([frame(U=99,u=100),frame(),frame(U=103,u=103)])
        r=await self.run_capture([a,b]);self.assertEqual(r['collection_status'],'PASS');self.assertEqual(len(r['sessions']),2)
        self.assertEqual(r['sessions'][0]['status'],'INVALIDATED');self.assertIsNone(r['sessions'][0]['book']);self.assertTrue(a.closed and b.closed)
    async def test_two_failures_stop_without_publishable_book(self):
        a=Socket([OSError('injected')]);b=Socket([OSError('injected')])
        r=await self.run_capture([a,b]);self.assertEqual(r['collection_status'],'BLOCKED');self.assertTrue(all(x['book'] is None for x in r['sessions']))
    async def test_silence_has_deadline_and_report(self):
        with patch('gor.collectors.binance_stream_capture.RECEIVE_TIMEOUT',0.01):
            r=await self.run_capture([Socket([]),Socket([])])
        self.assertEqual(r['collection_status'],'BLOCKED');self.assertIn('TimeoutError',r['sessions'][0]['error'])
    async def test_cancellation_waits_for_outstanding_rest_worker(self):
        import threading
        finished=threading.Event();release=threading.Event();started=asyncio.Event()
        loop=asyncio.get_running_loop()
        def slow_snapshot(*args):
            loop.call_soon_threadsafe(started.set)
            release.wait(2)
            finished.set()
            return snapshot()
        with tempfile.TemporaryDirectory() as d:
            with patch('gor.collectors.binance_stream_capture._connect',return_value=Socket([frame(U=99,u=100),TimeoutError('injected')])),patch('gor.collectors.binance_stream_capture.fetch',side_effect=slow_snapshot):
                task=asyncio.create_task(capture(Path(d)/'out',clock=SimulationClock(AT),target_updates=2))
                try:
                    await started.wait();await asyncio.sleep(.02)
                    task.cancel();await asyncio.sleep(.02)
                    task.cancel();await asyncio.sleep(.02)
                    self.assertFalse(task.done(),'capture returned while REST worker still running')
                finally:
                    release.set()
                    with self.assertRaises(asyncio.CancelledError):await task
                self.assertTrue(finished.is_set())
                report=json.loads((Path(d)/'out/report.json').read_text())
                self.assertEqual(report['collection_status'],'BLOCKED')
                self.assertEqual(report['sessions'][0]['status'],'INVALIDATED')
    async def test_limits_reject_before_connection(self):
        with tempfile.TemporaryDirectory() as d,patch('gor.collectors.binance_stream_capture._connect') as connect:
            with self.assertRaises(ValueError):await capture(Path(d)/'out',clock=SimulationClock(AT),target_updates=257)
            connect.assert_not_called()
    def test_redirect_is_never_followed(self):
        exc=ValueError('redirect')
        self.assertIs(FixedConnect(WS_URL).process_redirect(exc),exc)

if __name__=='__main__':unittest.main()
