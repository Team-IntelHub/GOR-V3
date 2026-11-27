"""Constructed RLC instrument and PAPER boundaries. No exchange connection."""
import asyncio
import base64
from copy import deepcopy
from datetime import timedelta
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import urllib.request

from gor.core.canonical import canonical_json
from gor.core.clock import SimulationClock
from gor.core.instruments import instrument,stream_url,symbol_from_url
from gor.collectors import binance_spot as rest
from gor.collectors.binance_stream import Book,StreamError,body_bytes,receipt,replay,decode_frame
from gor.collectors.binance_stream_capture import capture
from gor.collectors.bybit_spot import HttpResult
from gor.normalization.binance_stream import records
from gor.paper.simulation import DEFAULT_PROFILE,load_settings,entry_evidence,bind_assumptions
from gor.verification.frozen import _project_policy
from gor.verification.spot import VerificationIntegrityError
from gor.verification.persistence import build_verified_stream
from gor.paper.entry import build_paper_stream
from gor.storage.historical import InputRow,COLUMNS,RAW_COLUMNS,select_inputs
from gor.storage.input_manifest import FrozenInputs
from tests.test_binance_stream import packet,raw,AT,MS,SNAP
from tests.test_binance_stream_capture import Socket

ROOT=Path(__file__).resolve().parents[1]

def packet_for(symbol='RLCUSDT',seconds=0):
    p=deepcopy(packet());p['url']=stream_url(symbol)
    if symbol!='BTCUSDT':p['snapshot']['request_url']=rest.BASE_URL+rest.endpoints(symbol)['orderbook']
    at=AT+timedelta(seconds=seconds)
    frames=[]
    for item in p['frames']:
        d=json.loads(body_bytes(item));d['s']=symbol;d['E']=MS+seconds*1000
        if d['u']>100:d.update(b=[['99','20']],a=[['101','20']])
        frames.append(receipt(raw(d),at))
    p['frames']=frames
    p['snapshot']['requested_at']=p['snapshot']['received_at']=p['processed_at']=at
    return p

def row_for(symbol='RLCUSDT',seconds=0):
    at=AT+timedelta(seconds=seconds)
    ev,n=records(packet_for(symbol,seconds),processed_at=at);ev['supersedes_event_id']=None
    key=canonical_json(dict(venue='binance',symbol=symbol,type='spot'))
    return InputRow('market_snapshots',{k:n[k] for k in COLUMNS['market_snapshots']},{k:ev[k] for k in RAW_COLUMNS},key)

def frozen(rows,at):
    return FrozenInputs('rlc:offline','a'*64,select_inputs(rows,as_of=at,source_priorities={'binance':50}))

class InstrumentTests(unittest.TestCase):
    def test_only_explicit_pair_mapping_is_supported(self):
        self.assertEqual(instrument('RLCUSDT')['base_asset'],'RLC')
        self.assertEqual(instrument()['symbol'],'BTCUSDT')
        for bad in ('ETHUSDT','rlcusdt','RLCUSDT&x=y','RLCUSDT/../order',True,None,[]):
            with self.subTest(symbol=bad),self.assertRaises(ValueError):instrument(bad)
    def test_stream_urls_are_exact_and_cannot_redirect_scope(self):
        self.assertEqual(symbol_from_url(stream_url('RLCUSDT')),'RLCUSDT')
        for url in ('wss://example.com/ws/rlcusdt@depth@100ms',stream_url('RLCUSDT')+'?x=1','ws://data-stream.binance.vision/ws/rlcusdt@depth@100ms',None):
            with self.subTest(url=url),self.assertRaises(ValueError):symbol_from_url(url)
    def test_rlc_rest_urls_stay_fixed_public_get(self):
        self.assertEqual(rest.endpoints('RLCUSDT')['orderbook'],'/api/v3/depth?symbol=RLCUSDT&limit=100')
        worker_result=json.dumps(dict(body=base64.b64encode(raw(SNAP)).decode(),status=200,headers={},error=None)).encode()
        with patch.object(rest,'_run_worker',return_value=worker_result) as worker:
            response=rest._open(urllib.request.Request(rest.BASE_URL+rest.endpoints('RLCUSDT')['orderbook'],method='GET'),10)
        self.assertEqual(worker.call_args.args[0][-2:],['orderbook','RLCUSDT'])
        self.assertEqual(response.status,200)
    def test_order_endpoint_and_unknown_symbol_refuse_before_network(self):
        with patch.object(rest,'_open') as network:
            for endpoint,symbol in [('order','RLCUSDT'),('orderbook','ETHUSDT'),('orderbook','RLCUSDT&signature=bad')]:
                with self.subTest(endpoint=endpoint,symbol=symbol),self.assertRaises(ValueError):rest.fetch(endpoint,symbol,SimulationClock(AT))
            network.assert_not_called()
    def test_rest_payload_scope_requires_requested_instrument(self):
        book=rest.parse('orderbook','RLCUSDT',200,raw(SNAP))
        self.assertEqual(book.status,'VALID');self.assertEqual(book.events[0].content['symbol'],'RLCUSDT')
        self.assertIsNone(book.events[0].source_event_at)
        self.assertEqual(rest.parse('orderbook','RLCUSDT',200,raw(dict(SNAP,symbol='BTCUSDT'))).status,'INVALID')
        universe=dict(symbols=[dict(symbol='RLCUSDT',baseAsset='RLC',quoteAsset='USDT',status='TRADING',isSpotTradingAllowed=True,filters=[])])
        self.assertEqual(rest.parse('exchange_info','RLCUSDT',200,raw(universe)).status,'VALID')
        universe['symbols'][0]['baseAsset']='BTC'
        self.assertEqual(rest.parse('exchange_info','RLCUSDT',200,raw(universe)).status,'INVALID')

class StreamScopeTests(unittest.TestCase):
    def test_rlc_replay_and_normalization_keep_exact_identity_and_source_time(self):
        p=packet_for();book=replay(p);ev,n=records(p,processed_at=AT+timedelta(seconds=1))
        self.assertEqual(book,replay(deepcopy(p)))
        self.assertEqual(ev['symbol'],'RLCUSDT');self.assertEqual(n['attributes']['base_asset'],'RLC')
        self.assertEqual(n['source_event_at'],AT);self.assertEqual(n['available_at'],AT+timedelta(seconds=1))
        self.assertEqual(n['quality_flags'],[]);self.assertEqual(n['depth']['asks'][0],['101.000000000000','20.000000000000'])
    def test_same_prices_and_times_never_alias_btc_instrument_or_events(self):
        btc,bn=records(packet_for('BTCUSDT'),processed_at=AT);rlc,rn=records(packet_for(),processed_at=AT)
        for key in ('instrument_id','event_id'):self.assertNotEqual(btc[key],rlc[key])
        self.assertNotEqual(bn['snapshot_id'],rn['snapshot_id'])
    def test_mixed_url_or_event_symbols_fail_closed(self):
        for edit in (lambda p:p.update(url=stream_url('BTCUSDT')),lambda p:p['frames'].__setitem__(1,packet_for('BTCUSDT')['frames'][1])):
            p=packet_for();edit(p)
            with self.assertRaises(StreamError):replay(p)
    def test_rlc_snapshot_requires_matching_public_request_scope(self):
        for request_url in (None,rest.BASE_URL+rest.ENDPOINTS['orderbook'],'https://example.com/api/v3/depth?symbol=RLCUSDT&limit=100',rest.BASE_URL+rest.endpoints('RLCUSDT')['orderbook']+'&x=1'):
            p=packet_for()
            if request_url is None:p['snapshot'].pop('request_url')
            else:p['snapshot']['request_url']=request_url
            with self.subTest(request_url=request_url),self.assertRaisesRegex(StreamError,'SNAPSHOT_SCOPE_MISMATCH'):replay(p)
    def test_rlc_sequence_source_and_receipt_failures_remain_closed(self):
        for changes in ({'U':105,'u':105},{'E':MS+1},{'E':MS-5001},{'U':True},{'u':100,'U':101}):
            p=packet_for();frame=json.loads(body_bytes(p['frames'][1]));frame.update(changes)
            p['frames'][1]=receipt(raw(frame),AT)
            with self.subTest(changes=changes),self.assertRaises(StreamError):replay(p)
        p=packet_for();p['frames'][1]['received_at']=AT+timedelta(seconds=1)
        with self.assertRaises(StreamError):replay(p)
    def test_rlc_hash_tampering_and_unknown_depth_remain_closed(self):
        p=packet_for();p['frames'][1]['sha256']='0'*64
        with self.assertRaises(StreamError):replay(p)
        p=packet_for();frame=json.loads(body_bytes(p['frames'][1]));frame.update(b=[['99','0'],['98','0']]);p['frames'][1]=receipt(raw(frame),AT)
        with self.assertRaises(StreamError):replay(p)
    def test_import_cannot_backdate_rlc_capture(self):
        with self.assertRaises(StreamError):records(packet_for(),processed_at=AT-timedelta(seconds=1))

class PaperScopeTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup);self.root=Path(self.temp.name);(self.root/'config').mkdir()
        for name in ('risk.yaml','execution.yaml'):(self.root/'config'/name).write_bytes((ROOT/'config'/name).read_bytes())
        self.profile=deepcopy(DEFAULT_PROFILE);self.profile['symbol']='RLCUSDT';self.write()
    def write(self):
        (self.root/'config/paper_simulation.json').write_text(canonical_json(self.profile))
        self.hashes={p.name:sha256(p.read_bytes()).hexdigest() for p in (self.root/'config').iterdir()}
    def evidence(self,at=AT):
        return entry_evidence(self.root,self.hashes,row_for().normalized,at=at,notional_usd='100')
    def test_supported_rlc_profile_retains_500_capital_and_original_risk_bytes(self):
        before=(self.root/'config/risk.yaml').read_bytes();risk,_,profile=load_settings(self.root,self.hashes)
        self.assertEqual(profile['symbol'],'RLCUSDT');self.assertEqual(Decimal(risk['capital']['virtual_starting_cash_usd']),500)
        self.assertEqual(risk['account_type'],'paper');self.assertEqual((self.root/'config/risk.yaml').read_bytes(),before)
        obj=self.evidence();_project_policy(self.root,obj,self.hashes)
        self.assertEqual(obj['request']['base_asset'],'RLC');self.assertFalse(self.profile['real_orders_enabled'])
    def test_unknown_symbol_or_live_profile_cannot_pass(self):
        for key,value in [('symbol','ETHUSDT'),('mode','LIVE'),('real_orders_enabled',True),('real_account_kyc','VERIFIED'),('initial_cash_usd','1000'),('fee_source','ACTUAL')]:
            original=deepcopy(self.profile);self.profile[key]=value;self.write()
            with self.subTest(key=key),self.assertRaises(VerificationIntegrityError):load_settings(self.root,self.hashes)
            self.profile=original;self.write()
    def test_btc_snapshot_cannot_satisfy_rlc_profile(self):
        with self.assertRaises(VerificationIntegrityError):entry_evidence(self.root,self.hashes,row_for('BTCUSDT').normalized,at=AT,notional_usd='100')
    def test_request_base_fee_fx_and_risk_remain_bound(self):
        for section,key,value in [('request','symbol','BTCUSDT'),('request','base_asset','BTC'),('request','quote_ccy','USD'),('fees','taker_bps','0'),('fx','usd_per_quote','2'),('risk','cash_usd','1000')]:
            obj=self.evidence();obj[section][key]=value
            with self.subTest(section=section,key=key),self.assertRaises(VerificationIntegrityError):_project_policy(self.root,obj,self.hashes)
    def test_old_profile_hash_does_not_pin_changed_symbol(self):
        (self.root/'config/paper_simulation.json').write_text(canonical_json(DEFAULT_PROFILE))
        with self.assertRaises(VerificationIntegrityError):load_settings(self.root,self.hashes)
    def test_rlc_verifier_and_paper_ledger_replay_are_decimal_and_instrument_bound(self):
        obj=self.evidence();text=canonical_json(obj);decision=frozen([row_for()],AT)
        verified=build_verified_stream(decision,evidence_json=text,expected_evidence_sha256=sha256(text.encode()).hexdigest(),clock=SimulationClock(AT))
        report=json.loads(verified);self.assertEqual(report['verifications'][0]['status'],'PASS')
        self.assertEqual(report['detector_runs'][0]['detector_name'],'verified-request-adapter-NOT-DETECTOR')
        _,execution,_=load_settings(self.root,self.hashes)
        later=frozen([row_for(),row_for(seconds=1)],AT+timedelta(seconds=60))
        stream=build_paper_stream(verified,later,verified_inputs=decision,execution_config=execution,initial_cash_usd='500')
        self.assertEqual(stream,build_paper_stream(verified,later,verified_inputs=decision,execution_config=execution,initial_cash_usd='500'))
        rows=json.loads(stream);self.assertEqual(len(rows['paper_fills']),1)
        self.assertTrue(any(x['account']=='inventory:RLC' and x['currency']=='RLC' for x in rows['ledger_entries']))
        self.assertFalse(any(x['currency']=='BTC' for x in rows['ledger_entries']))
        balances={}
        for x in rows['ledger_entries']:
            key=(x['transaction_id'],x['currency']);balances[key]=balances.get(key,Decimal(0))+Decimal(x['amount'])
        self.assertFalse(any(balances.values()))
        self.assertIsInstance(rows['paper_fills'][0]['qty'],str)
    def test_stale_rlc_quotes_are_not_refreshed_by_request_creation(self):
        obj=self.evidence(AT+timedelta(seconds=6));text=canonical_json(obj)
        stream=json.loads(build_verified_stream(frozen([row_for()],AT+timedelta(seconds=6)),evidence_json=text,expected_evidence_sha256=sha256(text.encode()).hexdigest(),clock=SimulationClock(AT+timedelta(seconds=6))))
        self.assertEqual(stream['verifications'][0]['status'],'STALE')
    def test_future_capture_does_not_change_verified_decision(self):
        obj=self.evidence();text=canonical_json(obj);decision=frozen([row_for()],AT)
        base=build_verified_stream(decision,evidence_json=text,expected_evidence_sha256=sha256(text.encode()).hexdigest(),clock=SimulationClock(AT));_,execution,_=load_settings(self.root,self.hashes)
        a=json.loads(build_paper_stream(base,frozen([row_for(),row_for(seconds=1)],AT+timedelta(seconds=60)),verified_inputs=decision,execution_config=execution,initial_cash_usd='500'))
        b=json.loads(build_paper_stream(base,frozen([row_for()],AT+timedelta(seconds=60)),verified_inputs=decision,execution_config=execution,initial_cash_usd='500'))
        self.assertEqual(a['decisions'],b['decisions']);self.assertEqual(a['paper_orders'],b['paper_orders']);self.assertEqual(b['paper_fills'],[])

class RLCCaptureTests(unittest.IsolatedAsyncioTestCase):
    async def test_mocked_rlc_capture_selects_rlc_public_snapshot_and_closes(self):
        p=packet_for();frames=p['frames']+[receipt(raw(dict(e='depthUpdate',s='RLCUSDT',E=MS,U=103,u=103,b=[],a=[])),AT)]
        socket=Socket(frames)
        def snapshot(endpoint,symbol,clock):
            self.assertEqual((endpoint,symbol),('orderbook','RLCUSDT'));body=raw(SNAP)
            return HttpResult(endpoint,rest.BASE_URL+rest.endpoints(symbol)[endpoint],AT,AT,1,200,{},body,sha256(body).hexdigest())
        with tempfile.TemporaryDirectory() as d,patch('gor.collectors.binance_stream_capture._connect',return_value=socket) as connect,patch('gor.collectors.binance_stream_capture.fetch',side_effect=snapshot):
            result=await capture(Path(d)/'out',clock=SimulationClock(AT),target_updates=2,symbol='RLCUSDT')
        connect.assert_called_once_with('RLCUSDT');self.assertEqual(result['collection_status'],'PASS')
        self.assertEqual(result['orders_sent'],0);self.assertTrue(socket.closed)
        self.assertEqual(result['sessions'][0]['url'],stream_url('RLCUSDT'))
    async def test_unknown_instrument_rejected_before_files_or_connection(self):
        with tempfile.TemporaryDirectory() as d,patch('gor.collectors.binance_stream_capture._connect') as connect:
            target=Path(d)/'out'
            with self.assertRaises(ValueError):await capture(target,clock=SimulationClock(AT),symbol='ETHUSDT')
            self.assertFalse(target.exists());connect.assert_not_called()

if __name__=='__main__':unittest.main()
