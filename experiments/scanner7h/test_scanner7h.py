import copy, unittest
import scanner7h as s

class Tests(unittest.TestCase):
    def ledger(self):
        return dict(capital=1000.,cash=1000.,position=None,fees=0.,buys=0,sells=0,realized_pnl=0.,last_exit=0.)
    def test_roundtrip_fees_and_single_pool(self):
        x=self.ledger(); s.buy(x,'ETHUSDT',.01,2000.,1)
        self.assertAlmostEqual(x['cash'],979.98)
        with self.assertRaises(ValueError): s.buy(x,'SOLUSDT',1.,100.,2)
        s.sell(x,2000.,3,'timeout')
        self.assertAlmostEqual(x['cash'],999.96)
        self.assertAlmostEqual(x['fees'],.04)
        self.assertAlmostEqual(x['realized_pnl'],-.04)
        self.assertIsNone(x['position'])
    def test_reserve_refusal_is_atomic(self):
        x=self.ledger(); before=copy.deepcopy(x)
        with self.assertRaises(ValueError): s.buy(x,'BTCUSDT',1.,950.,1)
        self.assertEqual(x,before)
    def test_depth_and_slippage(self):
        b={'asks':[['10','1'],['11','1']],'bids':[['9','2']]}
        self.assertAlmostEqual(s.vwap(b,'BUY',2),10.5*1.0005)
        self.assertAlmostEqual(s.vwap(b,'SELL',2),9*.9995)
        with self.assertRaises(ValueError): s.vwap(b,'BUY',3)
    def test_quantity_floor(self):
        self.assertEqual(s.qty(20,3,{'step':'.1'}),6.6)
    def test_symbol_agnostic_net(self):
        rule={'step':'.001','min_qty':.001,'max_qty':1e6,'min_notional':5,'max_notional':1e9}
        rows=[[i*60,100.] for i in range(11)]
        b={'bidPrice':'99.78','askPrice':'99.8'}
        for symbol in ('AAAUSDT','BBBUSDT'):
            d=s.evaluate(symbol,rows,b,rule,600,1000)
            self.assertEqual(d['reason'],'net_estimate_not_positive')
        b={'bidPrice':'98.98','askPrice':'99.0'}
        d=s.evaluate('BBBUSDT',rows,b,rule,600,1000)
        self.assertEqual(d['reason'],'net_candidate')
        self.assertGreater(d['estimated_net'],0)
    def test_history_required(self):
        d=s.evaluate('X',[[0,100]],{'bidPrice':'99','askPrice':'99.1'},{},0,1000)
        self.assertEqual(d['reason'],'insufficient_history')

class HistoryTimeTests(unittest.TestCase):
    def setUp(self):
        self.rows=[[i*60,100.] for i in range(11)]
        self.book={'bidPrice':'98.98','askPrice':'99.0'}
        self.rule={'step':'.001','min_qty':.001,'max_qty':1e6,'min_notional':5,'max_notional':1e9}

    def evaluate(self,rows,now=600):
        return s.evaluate('TESTUSDT',rows,self.book,self.rule,now,1000)

    def assert_rejected(self,rows):
        result=self.evaluate(rows)
        self.assertEqual(result,{'symbol':'TESTUSDT','epoch':600,'action':'WAIT','reason':'invalid_history_time'})
        self.assertNotIn('estimated_net',result)

    def test_future_only_history_is_rejected(self):
        self.assert_rejected([[660+i*60,100.] for i in range(11)])

    def test_future_row_in_otherwise_valid_history_is_rejected(self):
        self.assert_rejected(self.rows+[[601,100.]])

    def test_invalid_history_times_are_rejected(self):
        for timestamp in (float('nan'),float('inf'),float('-inf'),True,False,'300',None,10**1000):
            with self.subTest(timestamp=repr(timestamp)):
                rows=copy.deepcopy(self.rows); rows[5][0]=timestamp
                self.assert_rejected(rows)

    def test_decreasing_history_is_rejected_without_sorting(self):
        rows=copy.deepcopy(self.rows); rows[4],rows[5]=rows[5],rows[4]
        before=copy.deepcopy(rows)
        self.assert_rejected(rows)
        self.assertEqual(rows,before)

    def test_invalid_old_timestamp_is_not_silently_discarded(self):
        self.assert_rejected([[float('-inf'),100.]]+self.rows)

    def test_malformed_rows_are_rejected(self):
        for row in ([],[300],[300,100,1],None,300,{'epoch':300},'300'):
            with self.subTest(row=row):
                rows=copy.deepcopy(self.rows); rows[5]=row
                self.assert_rejected(rows)

    def test_invalid_history_containers_are_rejected(self):
        for rows in (None,600,{},'history'):
            with self.subTest(rows=rows):
                self.assert_rejected(rows)

    def test_invalid_evaluation_times_raise_before_emitting_epoch(self):
        for now in (float('nan'),float('inf'),float('-inf'),True,False,'600',None,10**1000):
            with self.subTest(now=repr(now)):
                with self.assertRaisesRegex(ValueError,'^invalid_evaluation_time$'):
                    self.evaluate(self.rows,now)

    def test_valid_past_history_keeps_candidate_and_inputs(self):
        before=copy.deepcopy(self.rows)
        result=self.evaluate(self.rows)
        self.assertEqual(result['reason'],'net_candidate')
        self.assertGreater(result['estimated_net'],0)
        self.assertEqual(self.rows,before)

    def test_float_and_integer_times_have_identical_results(self):
        rows=[[float(timestamp),price] for timestamp,price in self.rows]
        self.assertEqual(self.evaluate(rows,600.),self.evaluate(self.rows))

    def test_equal_timestamps_are_allowed(self):
        self.assertEqual(self.evaluate(self.rows+[self.rows[-1][:]])['reason'],'net_candidate')

    def test_empty_history_keeps_insufficient_history(self):
        self.assertEqual(self.evaluate([]),{'symbol':'TESTUSDT','epoch':600,'action':'WAIT','reason':'insufficient_history','points':0})

    def test_expired_valid_rows_keep_same_candidate(self):
        self.assertEqual(self.evaluate([[-1800,100.]]+self.rows),self.evaluate(self.rows))

    def test_tuple_history_is_allowed(self):
        self.assertEqual(self.evaluate(tuple(tuple(row) for row in self.rows)),self.evaluate(self.rows))

if __name__=='__main__': unittest.main()
