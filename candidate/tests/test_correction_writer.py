"""Real PostgreSQL tests; only an explicitly named isolated corrections database."""
import os
import json
import hashlib
import unittest
from datetime import timedelta
from decimal import Decimal
from uuid import uuid4
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import psycopg
from psycopg.types.json import Jsonb
from gor.collectors.bybit_spot import HttpResult, parse
from gor.core.canonical import canonical_json
from gor.core.ids import deterministic_id
from gor.normalization.bybit_spot import normalize
from gor.storage.corrections import append_correction, CorrectionError
from gor.storage.historical import read_inputs
from tests.m1_05_fixtures import CUT, PRIORITIES

DSN = os.environ.get('GOR_CORRECTION_TEST_DSN')


def response(value, kind='quote', minute=1, bar_shift=0):
    at = CUT + timedelta(minutes=minute)
    opened = CUT - timedelta(minutes=5) + timedelta(minutes=bar_shift)
    if kind == 'quote':
        endpoint='tickers'
        result={'category':'spot','list':[{'symbol':'BTCUSDT','bid1Price':str(value),'ask1Price':str(value+1),'bid1Size':'1','ask1Size':'2','lastPrice':str(value),'volume24h':'3','turnover24h':'30'}]}
    else:
        endpoint='kline_1m'
        result={'category':'spot','symbol':'BTCUSDT','list':[[str(int(opened.timestamp()*1000)),str(value),str(value+1),str(value-1),str(value),'2',str(value*2)]]}
    body=json.dumps({'retCode':0,'retMsg':'OK','time':int(at.timestamp()*1000),'result':result},separators=(',',':')).encode()
    return HttpResult(endpoint,'https://fixture.invalid/bybit',at-timedelta(milliseconds=10),at,10.0,200,{},body,hashlib.sha256(body).hexdigest())


def insert_record(conn, table, record):
    from psycopg import sql
    vals=[Jsonb(v) if isinstance(v,dict) else v for v in record.values()]
    conn.execute(sql.SQL('INSERT INTO {} ({}) VALUES ({})').format(sql.Identifier(table),sql.SQL(',').join(map(sql.Identifier,record)),sql.SQL(',').join(sql.Placeholder() for _ in vals)),vals)


@unittest.skipUnless(DSN and os.environ.get('GOR_CORRECTION_FIXTURES')=='isolated-only','isolated corrections DSN required')
class CorrectionTests(unittest.TestCase):
    def setUp(self):
        self.conn=psycopg.connect(DSN)
        self.addCleanup(self.conn.close);self.addCleanup(self.conn.rollback)
        self.assertEqual(self.conn.execute('SELECT current_database()').fetchone()[0],'gor_m105_corrections_test')
        self.assertEqual(self.conn.execute('SELECT version_num FROM alembic_version').fetchone()[0],'0003_explicit_corrections')
        self.run=uuid4()
        self.iid=deterministic_id('instrument',{'venue':'bybit','symbol':'BTCUSDT','type':'spot'})
        self.conn.execute("INSERT INTO instruments(instrument_id,venue,symbol,instrument_type,base_asset,quote_asset) VALUES (%s,'bybit','BTCUSDT','spot','BTC','USDT')",(self.iid,))
        insert_record(self.conn,'collector_runs',dict(run_id=self.run,collector_version='test',code_revision='candidate',schema_revision='0003_explicit_corrections',source='synthetic',host='test',started_at=CUT,config={}))

    def root(self,kind='quote'):
        res=response(10,kind,0);parsed=parse(res.endpoint,'BTCUSDT',200,res.body)
        self.assertEqual(parsed.status,'VALID',parsed.reason_codes)
        ev=parsed.events[0]
        eid=deterministic_id('raw_event',{'provider':'bybit','kind':ev.event_kind,'instrument':self.iid,'content_sha256':ev.content_sha256})
        raw=dict(event_id=eid,provider='bybit',instrument_id=self.iid,source_event_at=ev.source_event_at,received_at=res.received_at,available_at=res.received_at,event_kind=ev.event_kind,payload=json.loads(ev.content_json),payload_sha256=ev.content_sha256,content_sha256=ev.content_sha256,schema_version='fixture',collector_version='fixture',market_type='spot',symbol='BTCUSDT')
        insert_record(self.conn,'raw_events',raw)
        instrument=dict(instrument_id=self.iid,venue='bybit',symbol='BTCUSDT',instrument_type='spot',base_asset='BTC',quote_asset='USDT')
        norm=normalize(raw,instrument,source_response_at=parsed.source_response_at,processed_at=CUT)
        insert_record(self.conn,norm.table,norm.record)
        return eid

    def correction(self,parent,value=12,kind='quote',minute=1,key='c1',seq=1,provenance=None,conn=None,bar_shift=0):
        res=response(value,kind,minute,bar_shift)
        ev=parse(res.endpoint,'BTCUSDT',200,res.body).events[0]
        return append_correction(conn or self.conn,predecessor_id=parent,correction_key=key,
            provenance=provenance or {'authority':'synthetic-operator','reference':'case:'+key,'reason':'explicit test correction','evidence_sha256':hashlib.sha256(('assertion:'+key).encode()).hexdigest()},
            run_id=self.run,seq=seq,res=res,content_sha256=ev.content_sha256,processed_at=res.received_at)

    def selected(self,at):
        # A separate transaction cannot see uncommitted fixtures. Same-connection
        # snapshot contract is tested under SERIALIZABLE from the first statement.
        return read_inputs(self.conn,as_of=at,source_priorities=PRIORITIES)

    def chain(self,kind):
        parent=self.root(kind)
        # Reading within current READ COMMITTED transaction is explicitly rejected;
        # test the pure selector through the actual SQL adapter after committing
        # is covered by the standalone acceptance runner.
        second=self.correction(parent,kind=kind)
        third=self.correction(second.event_id,10,kind,2,'c2',2)
        rows=self.conn.execute('SELECT event_id,supersedes_event_id,content_sha256 FROM raw_events ORDER BY available_at').fetchall()
        self.assertEqual(len(rows),3);self.assertEqual(len({r[0] for r in rows}),3)
        self.assertEqual(rows[0][2],rows[2][2]);self.assertEqual(rows[1][1],parent);self.assertEqual(rows[2][1],second.event_id)
        self.assertEqual(self.conn.execute('SELECT count(*) FROM raw_correction_assertions').fetchone()[0],2)
        self.assertEqual(self.conn.execute('SELECT count(*) FROM http_observations').fetchone()[0],2)

    def test_quote_return_to_content(self):self.chain('quote')
    def test_kline_return_to_content(self):self.chain('kline')

    def test_identical_retry(self):
        p=self.root();a=self.correction(p);b=self.correction(p)
        self.assertTrue(a.created);self.assertFalse(b.created);self.assertEqual(a.event_id,b.event_id)
        self.assertEqual(self.conn.execute('SELECT count(*) FROM raw_events').fetchone()[0],2)

    def test_idle_connection_does_not_commit(self):
        # Rejection must leave the caller's implicit outer transaction open.
        # Successful uncommitted visibility is checked by the acceptance script.
        self.conn.rollback()
        with psycopg.connect(DSN) as c:
            with self.assertRaises(CorrectionError):self.correction(uuid4(),conn=c)
            self.assertEqual(c.info.transaction_status,psycopg.pq.TransactionStatus.INTRANS)

    def test_retry_changed_latency_conflicts(self):
        p=self.root();self.correction(p)
        res=response(12);res.latency_ms=9.0
        ev=parse(res.endpoint,'BTCUSDT',200,res.body).events[0]
        with self.assertRaises(CorrectionError):
            append_correction(self.conn,predecessor_id=p,correction_key='c1',provenance={'authority':'synthetic-operator','reference':'case:c1','reason':'explicit test correction','evidence_sha256':hashlib.sha256(b'assertion:c1').hexdigest()},run_id=self.run,seq=1,res=res,content_sha256=ev.content_sha256,processed_at=res.received_at)

    def test_conflicting_retry(self):
        p=self.root();self.correction(p)
        with self.assertRaises(CorrectionError):self.correction(p,value=13)
        self.assertEqual(self.conn.execute('SELECT count(*) FROM raw_events').fetchone()[0],2)

    def test_changed_provenance_rejected(self):
        p=self.root();self.correction(p)
        with self.assertRaises(CorrectionError):self.correction(p,provenance={'authority':'synthetic-operator','reference':'changed','reason':'changed','evidence_sha256':'0'*64})

    def test_wrong_bar(self):
        p=self.root('kline')
        with self.assertRaises(CorrectionError):self.correction(p,kind='kline',bar_shift=1)
        self.assertEqual(self.conn.execute('SELECT count(*) FROM http_observations').fetchone()[0],0)

    def test_wrong_kind(self):
        p=self.root()
        with self.assertRaises(CorrectionError):self.correction(p,kind='kline')

    def test_missing_parent(self):
        with self.assertRaises(CorrectionError):self.correction(uuid4())

    def test_fork_rejected_atomically(self):
        p=self.root();self.correction(p)
        with self.assertRaises(CorrectionError):self.correction(p,13,key='fork',seq=2)
        self.assertEqual(self.conn.execute('SELECT count(*) FROM http_observations').fetchone()[0],1)

    def test_root_dedup_still_enforced(self):
        self.root()
        with self.assertRaises(psycopg.errors.UniqueViolation):
            with self.conn.transaction():self.root()

    def test_backwards_availability(self):
        p=self.root()
        with self.assertRaises(CorrectionError):self.correction(p,minute=-1)

    def test_missing_assertion_rejected_at_constraint_check(self):
        p=self.root()
        with self.assertRaises(psycopg.Error):
            with self.conn.transaction():
                self.conn.execute("INSERT INTO raw_events(event_id,provider,instrument_id,received_at,available_at,event_kind,payload,payload_sha256,content_sha256,schema_version,collector_version,supersedes_event_id) SELECT %s,provider,instrument_id,received_at,available_at,event_kind,payload,payload_sha256,content_sha256,schema_version,collector_version,event_id FROM raw_events WHERE event_id=%s",(uuid4(),p))
                self.conn.execute('SET CONSTRAINTS ALL IMMEDIATE')

    def test_autocommit_rejected(self):
        with psycopg.connect(DSN,autocommit=True) as c:
            with self.assertRaises(CorrectionError):self.correction(uuid4(),conn=c)


if __name__=='__main__':unittest.main(verbosity=2)
