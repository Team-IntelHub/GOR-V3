import base64,hashlib,importlib.util,importlib,json,tempfile,unittest
from pathlib import Path
from unittest.mock import patch
from gor.collectors.bybit_spot import HttpResult
from gor.core.clock import SimulationClock
from tests.test_binance_adapter import AT,BOOK,QUOTE,UNIVERSE

class CaptureTests(unittest.TestCase):
 def setUp(self):
  self.assertIsNotNone(importlib.util.find_spec('gor.collectors.binance_capture'),'Capture not implemented');self.m=importlib.import_module('gor.collectors.binance_capture')
 def fake(self,endpoint,symbol,clock):
  from gor.collectors.binance_spot import ENDPOINTS,BASE_URL
  b=json.dumps({'server_time':{'serverTime':1791813600000},'exchange_info':UNIVERSE,'orderbook':BOOK,'book_ticker':QUOTE}[endpoint]).encode()
  return HttpResult(endpoint,BASE_URL+ENDPOINTS[endpoint],AT,AT,1,200,{},b,hashlib.sha256(b).hexdigest())
 def test_capture_exact_bytes_normalized_unknown_time(self):
  with tempfile.TemporaryDirectory() as d,patch.object(self.m,'fetch',self.fake):
   r=self.m.capture(Path(d)/'new',clock=SimulationClock(AT));self.assertEqual(r['collection_status'],'PASS');self.assertEqual(r['paper_execution'],'BLOCKED_SOURCE_TIME_UNAVAILABLE');self.assertEqual(r['orders_sent'],0)
   for o in r['observations']:
    self.assertEqual(hashlib.sha256((Path(d)/'new'/o['body_file']).read_bytes()).hexdigest(),o['body_sha256'])
   self.assertEqual(len(r['normalized']),3);self.assertTrue(all(n['record']['source_event_at'] is None for n in r['normalized'] if n['table']=='market_snapshots'))
 def test_rate_limit_stops_remaining_requests(self):
  calls=[]
  def limited(ep,sym,clock):
   calls.append(ep);r=self.fake(ep,sym,clock);r.http_status=429;r.headers={'retry-after':'120'};return r
  with tempfile.TemporaryDirectory() as d,patch.object(self.m,'fetch',limited):r=self.m.capture(Path(d)/'new',clock=SimulationClock(AT))
  self.assertEqual(len(calls),1);self.assertEqual(r['collection_status'],'BLOCKED');self.assertEqual(r['observations'][0]['headers']['retry-after'],'120')
 def test_network_failure_persisted_without_market_snapshot(self):
  def fail(ep,sym,clock):return HttpResult(ep,'https://data-api.binance.vision/api/v3/time',AT,None,10,None,{},b'',None,'TimeoutError')
  with tempfile.TemporaryDirectory() as d,patch.object(self.m,'fetch',fail):
   r=self.m.capture(Path(d)/'new',clock=SimulationClock(AT));self.assertTrue((Path(d)/'new/report.json').exists());self.assertEqual(r['collection_status'],'BLOCKED');self.assertEqual(r['normalized'],[])
 def test_normalization_failure_retains_audit_report(self):
  with tempfile.TemporaryDirectory() as d,patch.object(self.m,'fetch',self.fake),patch.object(self.m,'normalize',side_effect=ValueError('invalid')):
   r=self.m.capture(Path(d)/'new',clock=SimulationClock(AT));self.assertEqual(r['collection_status'],'FAIL');self.assertTrue((Path(d)/'new/report.json').exists());self.assertEqual(r['normalized'],[]);self.assertIn('NORMALIZATION_FAILED',r['observations'][-1]['reason_codes'])
 def test_existing_evidence_cannot_be_overwritten(self):
  with tempfile.TemporaryDirectory() as d:
   with self.assertRaises(FileExistsError):self.m.capture(Path(d),clock=SimulationClock(AT))
if __name__=='__main__':unittest.main()
