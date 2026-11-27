"""Actual PostgreSQL checks in a fresh private task16 cluster only."""
from copy import deepcopy
from datetime import timedelta
import json,os,unittest
from pathlib import Path
import psycopg
from psycopg.rows import dict_row
from gor.collectors.binance_stream import StreamError, replay
from gor.core.canonical import canonical_json
from gor.core.clock import SimulationClock
from gor.storage.binance_stream import store_session
from gor.storage.historical import read_inputs
from gor.storage.input_manifest import FrozenInputs
from gor.verification.spot import _book
from tests.test_binance_stream import AT, packet, frame

@unittest.skipUnless(os.environ.get('GOR_STREAM_DSN'),'isolated stream database not configured')
class StreamStorageTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dsn=os.environ['GOR_STREAM_DSN'];assert 'gor_binance_test' in cls.dsn and ('gor-m105-stream-' in cls.dsn or 'gor-m105-simulation-' in cls.dsn) and 'socket-' in cls.dsn
    def connect(self):return psycopg.connect(self.dsn,row_factory=dict_row)
    def test_replay_persist_repeat_and_frozen_book_admission(self):
        with self.connect() as c:
            first=store_session(c,packet(),clock=SimulationClock(AT))
            second=store_session(c,packet(),clock=SimulationClock(AT+timedelta(seconds=1)))
            self.assertFalse(second['added']);self.assertEqual(first['snapshot'],second['snapshot'])
            self.assertEqual(canonical_json(first['raw']['payload']),canonical_json(second['raw']['payload']))
        with self.connect() as c:
            c.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
            selected=read_inputs(c,as_of=AT,source_priorities={'binance':50})
        frozen=FrozenInputs('task16','a'*64,selected)
        request=dict(instrument_id=str(first['snapshot']['instrument_id']),venue='binance',symbol='BTCUSDT',instrument_type='spot',quote_ccy='USDT',base_asset='BTC')
        depth=_book(frozen,str(first['snapshot']['snapshot_id']),request,AT,5000)
        self.assertEqual(str(depth['bids'][0][0]),'99.000000000000')
        with self.connect() as c:
            for table in ['paper_orders','paper_fills']:self.assertEqual(c.execute('SELECT count(*) AS n FROM '+table).fetchone()['n'],0)
    def test_import_availability_is_processing_completion(self):
        from unittest.mock import patch
        import gor.normalization.binance_stream as norm
        original=norm.replay;clock=SimulationClock(AT)
        def delayed(packet):
            result=original(packet);clock.advance_to(AT+timedelta(seconds=1));return result
        x=packet();x['frames'].append(frame(U=103,u=104,b=[['99','8']]))
        with patch.object(norm,'replay',side_effect=delayed):
            with self.connect() as c:out=store_session(c,x,clock=clock)
        self.assertEqual(out['raw']['available_at'],AT+timedelta(seconds=1))
        self.assertEqual(out['snapshot']['available_at'],AT+timedelta(seconds=1))
        self.assertEqual(out['snapshot']['source_event_at'],AT)
    def test_gap_and_tamper_create_no_raw_records(self):
        with self.connect() as c:
            before=c.execute('SELECT count(*) AS n FROM raw_events').fetchone()['n']
            for edit in [lambda x:x['frames'].append(frame(U=107,u=107)),lambda x:x['frames'][0].update(sha256='0'*64),lambda x:x.update(status='INVALIDATED')]:
                x=packet();edit(x)
                with self.assertRaises(StreamError):store_session(c,x,clock=SimulationClock(AT))
            self.assertEqual(c.execute('SELECT count(*) AS n FROM raw_events').fetchone()['n'],before)
    def test_append_only_and_rollback(self):
        with self.connect() as c:stored=store_session(c,packet(),clock=SimulationClock(AT))
        with self.assertRaises(psycopg.errors.RestrictViolation):
            with self.connect() as c:c.execute('UPDATE raw_events SET payload=payload WHERE event_id=%s',(stored['raw']['event_id'],))
        x=packet();x['frames'].append(frame(U=103,u=103,b=[['99','7']]))
        with self.assertRaisesRegex(RuntimeError,'injected'):
            with self.connect() as c:out=store_session(c,x,clock=SimulationClock(AT));raise RuntimeError('injected')
        with self.connect() as c:self.assertIsNone(c.execute('SELECT event_id FROM raw_events WHERE event_id=%s',(out['raw']['event_id'],)).fetchone())
    def test_live_original_message_roundtrip_and_reconstruction(self):
        p=Path(os.environ['GOR_STREAM_LIVE']);doc=json.loads((p/'report.json').read_text())
        self.assertEqual(doc['collection_status'],'PASS')
        session=next(s for s in doc['sessions'] if s['status']=='SYNCED')
        from gor.core.clock import SystemClock
        with self.connect() as c:result=store_session(c,session,clock=SystemClock())
        stored=result['raw']['payload'];self.assertEqual(canonical_json(stored['frames']),canonical_json(session['frames']))
        self.assertEqual(canonical_json(stored['snapshot']),canonical_json(session['snapshot']))
        actual=replay(stored);self.assertEqual(canonical_json(actual['depth']),canonical_json(result['snapshot']['depth']))
        self.assertEqual(actual['source_event_at'],result['snapshot']['source_event_at'])
        self.assertGreaterEqual(result['snapshot']['available_at'],actual['available_at'])

if __name__=='__main__':unittest.main()
