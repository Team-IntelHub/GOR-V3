"""Synthetic sequence/clock cases; no exchange connection."""
import base64
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import hashlib
import json
import unittest
from gor.collectors.binance_stream import Book, StreamError, receipt, replay, WS_URL

AT = datetime(2026, 10, 12, 15, tzinfo=timezone.utc)
MS = int(AT.timestamp()*1000)
SNAP = {'lastUpdateId':100,'bids':[['99','2'],['98','3']],'asks':[['101','4'],['102','5']]}
def raw(obj): return json.dumps(obj,separators=(',',':')).encode()
def frame(U=101,u=102,E=MS,b=None,a=None,at=AT):
    return receipt(raw(dict(e='depthUpdate',s='BTCUSDT',E=E,U=U,u=u,b=b or [],a=a or [])),at)
def book(): return Book(raw(SNAP),AT)
def packet():
    return dict(contract='gor-binance-stream-session-v1',url=WS_URL,
                snapshot=dict(receipt(raw(SNAP),AT),requested_at=AT,http_status=200),
                frames=[frame(U=99,u=100),frame()],processed_at=AT,
                status='SYNCED')

class StreamTests(unittest.TestCase):
    def test_normalization_replays_source_and_keeps_import_time(self):
        from gor.normalization.binance_stream import records
        x=packet();x['book']={'update_id':999999}
        raw_event,n=records(x,processed_at=AT+timedelta(seconds=10))
        self.assertEqual(n['attributes']['update_id'],102)
        self.assertEqual(n['source_event_at'],AT)
        self.assertEqual(n['available_at'],AT+timedelta(seconds=10))
        self.assertIsNone(raw_event['first_observation_id'])
        self.assertFalse(n['quality_flags'])
        with self.assertRaises(StreamError):records(x,processed_at=AT-timedelta(seconds=1))
    def test_snapshot_never_has_market_time_until_bridged(self):
        with self.assertRaisesRegex(StreamError,'NOT_SYNCED'): book().view(AT)
    def test_overlap_bridge_and_absolute_quantities(self):
        b=book(); self.assertTrue(b.apply(frame(U=100,b=[['99','1']]),AT))
        v=b.view(AT);self.assertEqual(v['depth']['bids'][0],['99.000000000000','1.000000000000'])
        self.assertEqual(v['source_event_at'],AT);self.assertEqual(v['update_id'],102)
    def test_zero_removal_and_unknown_deep_levels(self):
        b=book();b.apply(frame(b=[['99','0'],['97','100']],a=[['103','100']]),AT)
        v=b.view(AT);self.assertEqual(v['depth']['bids'],[['98.000000000000','3.000000000000']]);self.assertEqual(len(v['depth']['asks']),2)
    def test_duplicate_does_not_refresh_time(self):
        b=book();b.apply(frame(),AT);self.assertFalse(b.apply(frame(E=MS+100,at=AT+timedelta(milliseconds=100)),AT+timedelta(milliseconds=100)))
        self.assertEqual(b.view(AT+timedelta(milliseconds=100))['source_event_at'],AT)
    def test_gap_invalidates_and_cannot_be_repaired_in_place(self):
        b=book();b.apply(frame(),AT)
        with self.assertRaisesRegex(StreamError,'SEQUENCE_GAP'):b.apply(frame(U=104,u=105),AT)
        with self.assertRaisesRegex(StreamError,'INVALIDATED'):b.apply(frame(U=103,u=103),AT)
        with self.assertRaises(StreamError):b.view(AT)
    def test_new_snapshot_can_recover_separate_book(self):
        b=book()
        with self.assertRaises(StreamError):b.apply(frame(U=104,u=104),AT)
        fresh=Book(raw(dict(SNAP,lastUpdateId=104)),AT);fresh.apply(frame(U=105,u=105),AT)
        self.assertEqual(fresh.view(AT)['update_id'],105)
    def test_older_frame_ignored_without_rollback(self):
        b=book();b.apply(frame(),AT);self.assertFalse(b.apply(frame(U=99,u=100,b=[['99','8']]),AT));self.assertEqual(b.view(AT)['update_id'],102)
    def test_crossed_and_exhausted_books_invalidate(self):
        for changes,reason in [([['102','1']],'CROSSED'),([['99','0'],['98','0']],'COVERAGE_EXHAUSTED')]:
            b=book()
            with self.assertRaisesRegex(StreamError,reason):b.apply(frame(b=changes),AT)
            with self.assertRaises(StreamError):b.view(AT)
    def test_future_stale_and_regressed_source_times(self):
        for E,reason in [(MS+1,'FUTURE'),(MS-5001,'STALE')]:
            with self.assertRaisesRegex(StreamError,reason):book().apply(frame(E=E),AT)
        b=book();b.apply(frame(),AT)
        with self.assertRaisesRegex(StreamError,'TIME_REGRESSION'):b.apply(frame(U=103,u=103,E=MS-1),AT)
    def test_silence_expires_previously_synced_book(self):
        b=book();b.apply(frame(),AT)
        with self.assertRaisesRegex(StreamError,'STALE'):b.view(AT+timedelta(seconds=6))
        with self.assertRaises(StreamError):b.view(AT)
    def test_malformed_frames_all_invalidate(self):
        cases=[b'{"e":"depthUpdate","e":"depthUpdate"}',raw({'e':'serverShutdown','E':MS}),raw(dict(e='depthUpdate',s='ETHUSDT',E=MS,U=101,u=102,b=[],a=[])),raw(dict(e='depthUpdate',s='BTCUSDT',E=MS,U=True,u=102,b=[],a=[])),raw(dict(e='depthUpdate',s='BTCUSDT',E=MS,U=102,u=101,b=[],a=[])),raw(dict(e='depthUpdate',s='BTCUSDT',E=MS,U=101,u=102,b=[['99','1'],['99','2']],a=[])),raw(dict(e='depthUpdate',s='BTCUSDT',E=MS,U=101,u=102,b=[['99','-1']],a=[])),raw(dict(e='depthUpdate',s='BTCUSDT',E=MS,U=101,u=102,b=[],a=[],extra=1.5))]
        for body in cases:
            b=book()
            with self.subTest(body=body),self.assertRaises(StreamError):b.apply(receipt(body,AT),AT)
            with self.assertRaises(StreamError):b.view(AT)
    def test_hash_and_receipt_clock_fail_closed(self):
        for edit in [lambda f:f.update(sha256='0'*64),lambda f:f.update(received_at=AT+timedelta(seconds=1))]:
            f=frame();edit(f)
            with self.assertRaises(StreamError):book().apply(f,AT)
    def test_message_and_level_limits(self):
        with self.assertRaises(StreamError):receipt(b'x'*65537,AT)
        with self.assertRaises(StreamError):book().apply(frame(b=[[str(99-i/10000),'1'] for i in range(1001)]),AT)
    def test_replay_is_deterministic_and_hash_bound(self):
        x=packet();self.assertEqual(replay(x),replay(deepcopy(x)))
        x['frames'][1]['body_b64']=base64.b64encode(b'{}').decode()
        with self.assertRaises(StreamError):replay(x)
    def test_replay_rejects_gap_and_failed_status(self):
        for edit in [lambda x:x.update(status='INVALIDATED'),lambda x:x['frames'].append(frame(U=105,u=105))]:
            x=packet();edit(x)
            with self.assertRaises(StreamError):replay(x)
    def test_replay_checks_stream_before_snapshot_and_coverage(self):
        for edit in [lambda x:x.update(url='wss://example.com'),lambda x:x['snapshot'].update(requested_at=AT-timedelta(seconds=1)),lambda x:x['frames'].__setitem__(0,frame(U=101,u=101))]:
            x=packet();edit(x)
            with self.assertRaises(StreamError):replay(x)
    def test_obsolete_frame_cannot_hide_receipt_after_terminal_time(self):
        x=packet();x['frames'].append(frame(U=99,u=100,at=AT+timedelta(seconds=10)))
        with self.assertRaises(StreamError):replay(x)
    def test_duplicate_cannot_hide_clock_regression(self):
        b=book();b.apply(frame(),AT)
        later=AT+timedelta(milliseconds=100)
        b.apply(frame(at=later),later)
        with self.assertRaises(StreamError):b.apply(frame(U=103,u=103),AT)
    def test_replay_processing_cannot_backdate_receipt(self):
        x=packet();x['processed_at']=AT-timedelta(seconds=1)
        with self.assertRaises(StreamError):replay(x)

if __name__=='__main__':unittest.main()
