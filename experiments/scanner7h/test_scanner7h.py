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

if __name__=='__main__': unittest.main()
