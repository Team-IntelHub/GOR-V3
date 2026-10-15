"""Run only against the explicitly created disposable task15 database."""
import hashlib,json,os,unittest
from datetime import timedelta
from uuid import uuid4
from sqlalchemy import create_engine,text
from psycopg.rows import dict_row
import psycopg
from gor.collectors.binance_spot import fetch,BASE_URL,ENDPOINTS
from gor.collectors.bybit_spot import HttpResult
from gor.core.canonical import canonical_json
from gor.core.clock import SimulationClock
from gor.normalization.binance_spot import normalize
from gor.normalization.m1_03 import insert
from gor.storage.raw_ingest import insert_run,store_observation
from gor.storage.historical import read_inputs
from gor.storage.input_manifest import FrozenInputs
from gor.verification.spot import verify_spot
from tests.verifier_fixtures import evidence
from tests.test_binance_adapter import BOOK,QUOTE,UNIVERSE,AT

@unittest.skipUnless(os.environ.get('GOR_BINANCE_DSN'),'isolated Binance database not configured')
class BinanceStorageTests(unittest.TestCase):
 @classmethod
 def setUpClass(cls):
  cls.dsn=os.environ['GOR_BINANCE_DSN'];assert 'dbname=gor_binance_test' in cls.dsn and 'socket-' in cls.dsn
  cls.engine=create_engine(os.environ['GOR_DATABASE_URL'])
 def setUp(self):
  self.run=uuid4();self.clock=SimulationClock(AT+timedelta(seconds=1))
  with self.engine.begin() as c:insert_run(c,run_id=self.run,code_revision='task15-synthetic',schema_revision='0004_input_manifests',host='isolated-test',started_at=AT,config={},provider='binance')
 def observation(self,payload=BOOK,endpoint='orderbook',status=200):
  body=json.dumps(payload).encode();return HttpResult(endpoint,BASE_URL+ENDPOINTS[endpoint],AT,AT,1.25,status,{},body,hashlib.sha256(body).hexdigest())
 def store(self,res,seq=0):
  with self.engine.begin() as c:return store_observation(c,run_id=self.run,seq=seq,symbol='BTCUSDT',res=res,clock=self.clock,provider='binance')
 def test_live_receipts_roundtrip_when_provided(self):
  from pathlib import Path
  from datetime import datetime
  if not os.environ.get('GOR_BINANCE_LIVE'):self.skipTest('no current live capture supplied')
  folder=Path(os.environ['GOR_BINANCE_LIVE']);report=json.loads((folder/'report.json').read_text());self.assertEqual(report['collection_status'],'PASS')
  for seq,o in enumerate(report['observations']):
   body=(folder/o['body_file']).read_bytes();self.assertEqual(hashlib.sha256(body).hexdigest(),o['body_sha256'])
   req=datetime.fromisoformat(o['requested_at'].replace('Z','+00:00'));rcv=datetime.fromisoformat(o['received_at'].replace('Z','+00:00'))
   self.clock.advance_to(rcv+timedelta(milliseconds=1))
   res=HttpResult(o['endpoint'],o['url'],req,rcv,float(o['latency_ms']),o['http_status'],o['headers'],body,o['body_sha256'])
   stored=self.store(res,seq)
   with self.engine.connect() as c:
    original=c.execute(text('SELECT raw_payload FROM http_observations WHERE observation_id=:o'),{'o':stored.observation_id}).scalar();self.assertEqual(bytes(original),body)
   with psycopg.connect(self.dsn,row_factory=dict_row) as c:
    for eid in stored.event_ids:
     event=c.execute('SELECT * FROM raw_events WHERE event_id=%s',(eid,)).fetchone();i=c.execute('SELECT * FROM instruments WHERE instrument_id=%s',(event['instrument_id'],)).fetchone()
     norm=normalize(event,i,source_response_at=None,processed_at=self.clock.now());_,actual=insert(c,norm.table,norm.record)
     if norm.table=='market_snapshots':self.assertIsNone(actual['source_event_at']);self.assertIn('SOURCE_TIME_UNAVAILABLE',actual['quality_flags'])
 def test_default_bybit_storage_still_uses_bybit_identity(self):
  run=uuid4();body=json.dumps({'retCode':0,'time':1791813600000,'result':{'s':'BTCUSDT','ts':1791813599000,'b':[['99','1']],'a':[['100','2']]}}).encode()
  res=HttpResult('orderbook','https://api.bybit.com/v5/market/orderbook?category=spot&symbol=BTCUSDT&limit=50',AT,AT,1,200,{},body,hashlib.sha256(body).hexdigest())
  with self.engine.begin() as c:
   insert_run(c,run_id=run,code_revision='default-regression',schema_revision='0004_input_manifests',host='isolated',started_at=AT,config={})
   out=store_observation(c,run_id=run,seq=0,symbol='BTCUSDT',res=res,clock=self.clock)
   self.assertEqual(out.parse_status,'VALID');self.assertEqual(c.execute(text('SELECT source FROM http_observations WHERE observation_id=:o'),{'o':out.observation_id}).scalar(),'bybit')
   self.assertEqual(c.execute(text('SELECT provider FROM raw_events WHERE event_id=:e'),{'e':out.event_ids[0]}).scalar(),'bybit')
 def test_wrong_provider_run_is_rejected(self):
  run=uuid4()
  with self.engine.begin() as c:insert_run(c,run_id=run,code_revision='fixture',schema_revision='0004_input_manifests',host='isolated',started_at=AT,config={})
  with self.assertRaisesRegex(ValueError,'run/provider'):
   with self.engine.begin() as c:store_observation(c,run_id=run,seq=0,symbol='BTCUSDT',res=self.observation(),clock=self.clock,provider='binance')
 def test_original_bytes_and_provider_versions(self):
  res=self.observation();r=self.store(res)
  with self.engine.connect() as c:
   o=c.execute(text('SELECT * FROM http_observations WHERE observation_id=:o'),{'o':r.observation_id}).mappings().one()
   self.assertEqual(bytes(o['raw_payload']),res.body);self.assertEqual(o['source'],'binance');self.assertEqual(o['received_at'],AT);self.assertIn('binance',o['collector_version'])
   self.assertEqual(c.execute(text('SELECT source_event_at FROM raw_events WHERE event_id=:e'),{'e':r.event_ids[0]}).scalar(),None)
 def test_repeated_payload_keeps_first_availability(self):
  a=self.store(self.observation());self.clock.advance_to(AT+timedelta(seconds=20));b=self.store(self.observation(),seq=1)
  self.assertEqual(a.event_ids,b.event_ids);self.assertEqual(b.new_events,0);self.assertEqual(b.repeat_links,1)
  with self.engine.connect() as c:
   old=c.execute(text('SELECT available_at FROM raw_events WHERE event_id=:e'),{'e':a.event_ids[0]}).scalar();self.assertLess(old,AT+timedelta(seconds=20))
 def test_error_and_server_time_retained_without_events(self):
  for seq,res in enumerate([self.observation({'code':-1003},status=429),self.observation({'serverTime':1791813600000},'server_time')]):
   r=self.store(res,seq);self.assertEqual(r.event_ids,[]);self.assertIn(r.parse_status,['INVALID','NO_EVENT'])
 def test_quote_and_single_pair_universe(self):
  for seq,(data,endpoint) in enumerate([(QUOTE,'book_ticker'),(UNIVERSE,'exchange_info')]):
   r=self.store(self.observation(data,endpoint),seq);self.assertEqual(r.parse_status,'VALID');self.assertEqual(len(r.event_ids),1)
 def test_tamper_and_wrong_url_never_store(self):
  for attr,value in [('sha256_at_receipt','0'*64),('request_url','https://api.bybit.com/v5/market/orderbook'),('error','INCOMPLETE')]:
   r=self.observation();setattr(r,attr,value)
   with self.assertRaises(ValueError):self.store(r)
  with self.engine.connect() as c:self.assertEqual(c.execute(text('SELECT count(*) FROM http_observations WHERE run_id=:r'),{'r':self.run}).scalar(),0)
 def test_atomic_rollback(self):
  with self.assertRaisesRegex(RuntimeError,'injected'):
   with self.engine.begin() as c:
    store_observation(c,run_id=self.run,seq=0,symbol='BTCUSDT',res=self.observation(),clock=self.clock,provider='binance');raise RuntimeError('injected')
  with self.engine.connect() as c:self.assertEqual(c.execute(text('SELECT count(*) FROM http_observations WHERE run_id=:r'),{'r':self.run}).scalar(),0)
 def test_normalized_persisted_frozen_paper_refusal(self):
  result=self.store(self.observation())
  with psycopg.connect(self.dsn,row_factory=dict_row) as c:
   event=c.execute('SELECT * FROM raw_events WHERE event_id=%s',(result.event_ids[0],)).fetchone();instrument=c.execute('SELECT * FROM instruments WHERE instrument_id=%s',(event['instrument_id'],)).fetchone()
   n=normalize(event,instrument,source_response_at=None,processed_at=AT+timedelta(seconds=2));added,stored=insert(c,n.table,n.record)
   n2=normalize(event,instrument,source_response_at=None,processed_at=AT+timedelta(seconds=10));added2,stored2=insert(c,n2.table,n2.record)
   self.assertFalse(added2);self.assertEqual(stored,stored2)
  with psycopg.connect(self.dsn) as c:
   c.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY');s=read_inputs(c,as_of=AT+timedelta(seconds=15),source_priorities={'binance':50})
  frozen=FrozenInputs('task15-test','a'*64,s)
  obj=evidence(at=AT+timedelta(seconds=15));obj['request'].update(instrument_id=str(event['instrument_id']),venue='binance',entry_snapshot_id=str(stored['snapshot_id']),exit_snapshot_id=str(stored['snapshot_id']))
  obj['fees']['venue']='binance';obj['availability'].update(venue='binance',instrument_id=str(event['instrument_id']));obj['risk'].update(venue='binance',instrument_id=str(event['instrument_id']))
  raw=canonical_json(obj);report=verify_spot(frozen,evidence_json=raw,expected_evidence_sha256=hashlib.sha256(raw.encode()).hexdigest(),clock=SimulationClock(AT+timedelta(seconds=15)))
  out=json.loads(report) if isinstance(report,str) else report
  self.assertEqual(out['status'],'UNVERIFIABLE');self.assertIn('QUOTE_OR_QUALITY_INVALID',out['reason_codes'])
  with self.engine.connect() as c:
   for table in ['paper_orders','paper_fills']:self.assertEqual(c.execute(text('SELECT count(*) FROM '+table)).scalar(),0)
if __name__=='__main__':unittest.main()
