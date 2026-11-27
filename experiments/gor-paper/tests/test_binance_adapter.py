"""Constructed Binance responses; not live market evidence."""
import copy, hashlib, importlib, importlib.util, io, json, unittest, urllib.error
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from unittest.mock import patch
from gor.core.clock import SimulationClock
from gor.core.canonical import canonical_json
from gor.core.ids import deterministic_id
AT=datetime(2026,10,12,14,tzinfo=timezone.utc)
BOOK={'lastUpdateId':12345678901234567,'bids':[['99.12345678','2.5'],['99','4']],'asks':[['100','2'],['101','3']]}
QUOTE={'symbol':'BTCUSDT','bidPrice':'99','bidQty':'1','askPrice':'100','askQty':'2'}
UNIVERSE={'timezone':'UTC','serverTime':1791813600000,'rateLimits':[],'symbols':[{'symbol':'BTCUSDT','status':'TRADING','baseAsset':'BTC','quoteAsset':'USDT','isSpotTradingAllowed':True,'filters':[]}]}
class Response(io.BytesIO):
 def __init__(self,body,status=200,headers=None):
  super().__init__(body);self.status=status;self.headers=headers or {'Content-Type':'application/json'}
class AdapterTests(unittest.TestCase):
 def setUp(self):
  for name in ('gor.collectors.binance_spot','gor.normalization.binance_spot'):self.assertIsNotNone(importlib.util.find_spec(name),'Binance adapter not implemented')
  self.c=importlib.import_module('gor.collectors.binance_spot');self.n=importlib.import_module('gor.normalization.binance_spot')
 def parse(self,payload=None,endpoint='orderbook',status=200):return self.c.parse(endpoint,'BTCUSDT',status,json.dumps(BOOK if payload is None else payload).encode())
 def event(self,payload=None,endpoint='orderbook'):
  p=self.parse(payload,endpoint);self.assertEqual(p.status,'VALID');ev=p.events[0];iid=deterministic_id('instrument',{'venue':'binance','symbol':'BTCUSDT','type':'spot'})
  e=dict(event_id=deterministic_id('raw_event',{'provider':'binance','kind':ev.event_kind,'instrument':iid,'content_sha256':ev.content_sha256}),provider='binance',market_type='spot',symbol='BTCUSDT',instrument_id=iid,source_event_at=None,received_at=AT,available_at=AT,event_kind=ev.event_kind,payload=ev.content,content_sha256=ev.content_sha256)
  return e,dict(instrument_id=iid,venue='binance',symbol='BTCUSDT',instrument_type='spot',base_asset='BTC',quote_asset='USDT')
 def norm(self,payload=None,endpoint='orderbook',processed_at=None):
  e,i=self.event(payload,endpoint);return self.n.normalize(e,i,source_response_at=None,processed_at=processed_at or AT+timedelta(milliseconds=1))
 def test_parse_depth_exact_numbers_and_unknown_time(self):
  r=self.parse();self.assertEqual(r.status,'VALID');e=r.events[0];self.assertEqual(e.content['lastUpdateId'],12345678901234567);self.assertEqual(e.content['bids'][0][0],'99.12345678');self.assertIsNone(e.source_event_at);self.assertIsNone(r.source_response_at);self.assertEqual(e.content_sha256,hashlib.sha256(e.content_json.encode()).hexdigest())
 def test_quote_and_universe_pair_scope(self):
  self.assertEqual(self.parse(QUOTE,'book_ticker').events[0].event_kind,'quote');u=self.parse(UNIVERSE,'exchange_info');self.assertEqual(u.events[0].event_kind,'universe');self.assertIsNone(u.events[0].source_event_at)
  for endpoint,payload in [('book_ticker',dict(QUOTE,symbol='ETHUSDT')),('exchange_info',dict(UNIVERSE,symbols=[]))]:self.assertEqual(self.parse(payload,endpoint).status,'INVALID')
 def test_server_clock_is_not_market_event(self):
  r=self.parse({'serverTime':1791813600000},'server_time');self.assertEqual(r.status,'NO_EVENT');self.assertEqual(r.events,[]);self.assertIsNotNone(r.source_response_at)
 def test_http_errors_and_error_envelope(self):
  for status in [301,400,403,418,429,451,500,503]:
   r=self.parse(status=status);self.assertEqual(r.status,'INVALID');self.assertEqual(r.events,[])
  self.assertEqual(self.parse({'code':-1121,'msg':'Invalid symbol'}).status,'INVALID')
 def test_invalid_json_constants_duplicates_shapes(self):
  for b in [b'null',b'[]',b'{',b'{"lastUpdateId":1,"lastUpdateId":2}',b'{"x":NaN}',b'{"x":Infinity}']:self.assertEqual(self.c.parse('orderbook','BTCUSDT',200,b).status,'INVALID')
 def test_invalid_decimal_rejected(self):
  for v in ['0','-1','NaN','Infinity','0.0000000000001','1000000000000000000',1.23,True]:
   b=copy.deepcopy(BOOK);b['bids'][0][1]=v
   with self.subTest(v=v):self.assertEqual(self.parse(b).status,'INVALID')
 def test_empty_unsorted_duplicate_crossed_locked_books(self):
  bad=[dict(BOOK,bids=[]),dict(BOOK,asks=[]),dict(BOOK,bids=[['99','1'],['100','1']]),dict(BOOK,asks=[['100','1'],['100','2']]),dict(BOOK,asks=[['99','1']]),dict(BOOK,asks=[['99.12345678','1']])]
  for b in bad:self.assertEqual(self.parse(b).status,'INVALID')
 def test_bad_update_id_and_excess_depth(self):
  for v in [True,-1,1.5,'1',None]:self.assertEqual(self.parse(dict(BOOK,lastUpdateId=v)).status,'INVALID')
  self.assertEqual(self.parse(dict(BOOK,asks=[['100','1']]*101)).status,'INVALID')
 def test_normalized_contract_and_flags(self):
  r=self.norm();n=r.record;self.assertEqual(r.table,'market_snapshots');self.assertEqual(n['bid'],Decimal('99.12345678'));self.assertEqual(n['depth']['asks'][0],['100.000000000000','2.000000000000']);self.assertIsNone(n['source_event_at']);self.assertIn('SOURCE_TIME_UNAVAILABLE',n['quality_flags']);self.assertEqual(n['attributes']['quote_ccy'],'USDT');self.assertEqual(n['attributes']['base_asset'],'BTC');self.assertEqual(n['attributes']['update_id'],BOOK['lastUpdateId'])
 def test_delayed_normalization_does_not_make_old_data_fresh(self):
  a=self.norm().record;b=self.norm(processed_at=AT+timedelta(days=1)).record;self.assertEqual(a['snapshot_id'],b['snapshot_id']);self.assertIsNone(b['source_event_at']);self.assertIn('SOURCE_TIME_UNAVAILABLE',b['quality_flags'])
 def test_normalizer_hash_scope_and_time_spoofing(self):
  for k,v in [('content_sha256','0'*64),('source_event_at',AT),('provider','bybit'),('symbol','ETHUSDT'),('available_at',AT-timedelta(seconds=1))]:
   e,i=self.event();e[k]=v
   with self.subTest(k=k),self.assertRaises(ValueError):self.n.normalize(e,i,source_response_at=None,processed_at=AT)
  e,i=self.event()
  with self.assertRaises(ValueError):self.n.normalize(e,i,source_response_at=None,processed_at=AT-timedelta(seconds=1))
 def test_rehashed_invalid_payload_revalidated(self):
  e,i=self.event();e['payload']['asks']=[];e['content_sha256']=hashlib.sha256(canonical_json(e['payload']).encode()).hexdigest()
  with self.assertRaises(ValueError):self.n.normalize(e,i,source_response_at=None,processed_at=AT)
 def test_quote_no_depth_universe_no_account_claim(self):
  n=self.norm(QUOTE,'book_ticker').record;self.assertIsNone(n['depth']);self.assertIn('NO_ORDERBOOK_DEPTH',n['quality_flags']);u=self.norm(UNIVERSE,'exchange_info');self.assertEqual(u.table,'universe_snapshots');self.assertEqual(u.record['member_count'],1)
  b=copy.deepcopy(UNIVERSE);b['symbols'][0]['status']='HALT';self.assertEqual(self.parse(b,'exchange_info').status,'INVALID')
 def test_fixed_get_no_credentials_safe_headers(self):
  def opener(req,timeout):
   self.assertEqual(req.get_method(),'GET');self.assertEqual(req.full_url,'https://data-api.binance.vision/api/v3/depth?symbol=BTCUSDT&limit=100');self.assertLessEqual(timeout,10);self.assertFalse(any('api-key' in k.lower() or 'authorization' in k.lower() for k in req.headers));return Response(json.dumps(BOOK).encode(),headers={'Set-Cookie':'private','X-MBX-USED-WEIGHT-1M':'5'})
  with patch.object(self.c,'_open',opener):r=self.c.fetch('orderbook','BTCUSDT',SimulationClock(AT))
  self.assertEqual(r.http_status,200);self.assertIsNone(r.error);self.assertNotIn('set-cookie',r.headers);self.assertEqual(r.headers['x-mbx-used-weight-1m'],'5');self.assertEqual(r.sha256_at_receipt,hashlib.sha256(r.body).hexdigest())
 def test_scope_rejected_before_network(self):
  for ep,sym in [('order','BTCUSDT'),('orderbook','ETHUSDT'),('orderbook','BTCUSDT&x=y')]:
   with self.assertRaises(ValueError):self.c.fetch(ep,sym,SimulationClock(AT))
 def test_timeout_rate_limit_no_hidden_retry(self):
  calls=[]
  def limited(req,timeout):calls.append(req.full_url);raise urllib.error.HTTPError(req.full_url,429,'limited',{'Retry-After':'60'},io.BytesIO(b'{"code":-1003}'))
  with patch.object(self.c,'_open',limited):r=self.c.fetch('orderbook','BTCUSDT',SimulationClock(AT))
  self.assertEqual(len(calls),1);self.assertEqual(r.http_status,429);self.assertEqual(r.headers['retry-after'],'60');self.assertTrue(r.ok_transport)
  with patch.object(self.c,'_open',side_effect=TimeoutError('timeout')):r=self.c.fetch('orderbook','BTCUSDT',SimulationClock(AT))
  self.assertFalse(r.ok_transport);self.assertIsNotNone(r.error)
 def test_body_cap_and_clock_regression(self):
  with patch.object(self.c,'_open',return_value=Response(b'x'*(self.c.MAX_BYTES+1))):r=self.c.fetch('orderbook','BTCUSDT',SimulationClock(AT))
  self.assertEqual(r.error,'BODY_TOO_LARGE');self.assertFalse(r.ok_transport)
  class BadClock:
   def __init__(self):self.i=0
   def now(self):self.i+=1;return AT-timedelta(seconds=self.i)
  with patch.object(self.c,'_open',return_value=Response(json.dumps(BOOK).encode())):r=self.c.fetch('orderbook','BTCUSDT',BadClock())
  self.assertEqual(r.error,'CLOCK_REGRESSION');self.assertFalse(r.ok_transport)
 def test_extra_json_float_is_rejected_before_normalization(self):
  self.assertEqual(self.parse(dict(BOOK,unexpected=1.5)).status,'INVALID')
 def test_declared_length_truncation_is_unusable(self):
  body=json.dumps(BOOK).encode()
  with patch.object(self.c,'_open',return_value=Response(body,headers={'Content-Length':str(len(body)+10)})):
   r=self.c.fetch('orderbook','BTCUSDT',SimulationClock(AT))
  self.assertFalse(r.ok_transport);self.assertEqual(r.error,'INCOMPLETE_BODY')
 def test_failed_body_retains_status_and_retry_after(self):
  class Broken(Response):
   def read(self,*args):raise TimeoutError('body timeout')
  with patch.object(self.c,'_open',return_value=Broken(b'',status=429,headers={'Retry-After':'60'})):
   r=self.c.fetch('orderbook','BTCUSDT',SimulationClock(AT))
  self.assertFalse(r.ok_transport);self.assertEqual(r.http_status,429);self.assertEqual(r.headers.get('retry-after'),'60')
 def test_worker_has_total_deadline_and_is_terminated(self):
  import sys,time
  self.assertTrue(hasattr(self.c,'_run_worker'),'total deadline worker not implemented')
  started=time.monotonic()
  with self.assertRaises(TimeoutError):self.c._run_worker([sys.executable,'-c','import time; time.sleep(2)'],timeout=0.08)
  self.assertLess(time.monotonic()-started,1)
 def test_redirects_refused(self):self.assertIsNone(self.c.NoRedirect().redirect_request(None,None,302,'redirect',{},'https://example.com/'))
if __name__=='__main__':unittest.main()
