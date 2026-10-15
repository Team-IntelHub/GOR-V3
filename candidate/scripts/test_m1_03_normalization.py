import copy
import unittest
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from uuid import UUID

from gor.core.canonical import canonical_json
from gor.normalization.bybit_spot import normalize, NormalizationError, decimal

T = datetime(2026, 10, 8, 17, 10, tzinfo=timezone.utc)
IID = UUID('00000000-0000-0000-0000-000000000001')
INST = dict(instrument_id=IID, venue='bybit', symbol='BTCUSDT', instrument_type='spot', base_asset='BTC', quote_asset='USDT')

def event(kind='kline'):
    payload = {'symbol': 'BTCUSDT', 'interval':'1', 'bar':['1791479340000','100','103','99','102','2','202']}
    e = dict(event_id=UUID('00000000-0000-0000-0000-000000000002'), instrument_id=IID,
             provider='bybit',market_type='spot',symbol='BTCUSDT',received_at=T+timedelta(seconds=2),
             available_at=T+timedelta(seconds=3),source_event_at=None,event_kind=kind,payload=payload)
    seal(e)
    return e

def seal(e):
    e['content_sha256']=sha256(canonical_json(e['payload']).encode()).hexdigest()

def run(e, **kw):
    return normalize(e,kw.pop('instrument',INST),source_response_at=kw.pop('response',T+timedelta(seconds=1)),
                     processed_at=kw.pop('processed',T+timedelta(hours=1)))

class Rules(unittest.TestCase):
    def test_closed_bar(self):
        r=run(event()); self.assertEqual(r.table,'klines'); self.assertIsNone(r.record['trades'])
    def test_old_partial_never_becomes_final(self):
        e=event();e['payload']['bar'][0]='1791479400000';seal(e)
        self.assertEqual(run(e).reason,'OPEN_AT_OBSERVATION')
    def test_closed_boundary_needs_grace(self):
        self.assertEqual(run(event(),response=T).reason,'OPEN_AT_OBSERVATION')
    def test_missing_response_cannot_prove_closure(self):
        self.assertEqual(run(event(),response=None).reason,'CLOSURE_UNVERIFIABLE')
    def test_future_response_refused(self):
        with self.assertRaises(NormalizationError): run(event(),response=T+timedelta(minutes=3))
    def test_bad_ohlc_refused(self):
        e=event();e['payload']['bar'][2]='101';seal(e)
        with self.assertRaises(NormalizationError): run(e)
    def test_hash_tamper_refused(self):
        e=event();e['payload']['bar'][1]='101'
        with self.assertRaises(NormalizationError): run(e)
    def test_wrong_instrument_refused(self):
        i=copy.deepcopy(INST);i['quote_asset']='USD'
        with self.assertRaises(NormalizationError): run(event(),instrument=i)
    def test_before_raw_availability_refused(self):
        with self.assertRaises(NormalizationError): run(event(),processed=T)
    def test_decimal_float_refused(self):
        with self.assertRaises(NormalizationError): decimal(1.2)
    def test_decimal_nan_refused(self):
        with self.assertRaises(NormalizationError): decimal('NaN')
    def test_precision_loss_refused(self):
        with self.assertRaises(NormalizationError): decimal('1.0000000000001')
    def test_negative_volume_refused(self):
        e=event();e['payload']['bar'][5]='-1';seal(e)
        with self.assertRaises(NormalizationError): run(e)
    def test_versioned_id_stable_despite_processing_delay(self):
        a=run(event()).record;b=run(event(),processed=T+timedelta(hours=2)).record
        self.assertEqual(a['kline_id'],b['kline_id']);self.assertNotEqual(a['available_at'],b['available_at'])
    def test_unaligned_bar_refused(self):
        e=event();e['payload']['bar'][0]='1791479340001';seal(e)
        with self.assertRaises(NormalizationError): run(e)
    def test_source_time_not_fabricated(self):
        e=event();e['source_event_at']=T
        with self.assertRaises(NormalizationError): run(e)
    def test_quote_units_and_unknown_source_time(self):
        e=event('quote');e['payload']={'symbol':'BTCUSDT','bid1Price':'100','ask1Price':'101','bid1Size':'1','ask1Size':'2','lastPrice':'100.5','volume24h':'10','turnover24h':'1000'};seal(e)
        r=run(e).record
        self.assertIsNone(r['source_event_at']);self.assertIsNone(r['depth'])
        self.assertEqual(r['attributes']['volume_24h_unit'],'BTC')
        self.assertIn('NO_ORDERBOOK_DEPTH',r['quality_flags'])
    def test_crossed_quote_refused(self):
        e=event('quote');e['payload']={'symbol':'BTCUSDT','bid1Price':'102','ask1Price':'101','bid1Size':'1','ask1Size':'2','lastPrice':'100.5','volume24h':'10','turnover24h':'1000'};seal(e)
        with self.assertRaises(NormalizationError): run(e)
    def test_orderbook_source_time_and_depth(self):
        e=event('orderbook');e['payload']={'s':'BTCUSDT','ts':1791479400000,'b':[['100','1'],['99','2']],'a':[['101','1'],['102','2']]};e['source_event_at']=T;seal(e)
        r=run(e).record;self.assertEqual(r['source_event_at'],T);self.assertEqual(len(r['depth']['bids']),2)
    def test_unsorted_book_refused(self):
        e=event('orderbook');e['payload']={'s':'BTCUSDT','ts':1791479400000,'b':[['99','1'],['100','2']],'a':[['101','1']]};e['source_event_at']=T;seal(e)
        with self.assertRaises(NormalizationError): run(e)
    def test_universe_is_single_instrument(self):
        e=event('universe');e['payload']={'symbol':'BTCUSDT','baseCoin':'BTC','quoteCoin':'USDT','status':'Trading'};seal(e)
        self.assertEqual(run(e).record['member_count'],1)
    def test_universe_unknown_status_refused(self):
        e=event('universe');e['payload']={'symbol':'BTCUSDT','baseCoin':'BTC','quoteCoin':'USDT','status':'Unknown'};seal(e)
        with self.assertRaises(NormalizationError): run(e)

if __name__=='__main__': unittest.main(verbosity=2)
