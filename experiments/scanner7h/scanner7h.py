"""Public Binance spot data, simulated fills only. No signed/order endpoints."""
import argparse, datetime, fcntl, hashlib, json, math, os, time, urllib.request
from decimal import Decimal, ROUND_DOWN
from pathlib import Path

CONFIG = dict(capital_usdt=1000, duration_s=25200, interval_s=60,
              quote='USDT', minimum_quote_volume_24h=5000000,
              reserve_share=.10, order_share=.02, maximum_positions=1,
              fee=.001, slippage=.0005, conservative_roundtrip=.004,
              entry_discount=.0015, fast_floor=.995, target=.008,
              stop=.006, position_timeout_s=1800, cooldown_s=120,
              history_s=1200, fast_s=180, warmup_s=540,
              max_spread=.003, maximum_rest_s=5,
              assumptions='PAPER only; no actual fills, queue, partial fills or liquidation. Local REST age is checked; underlying spot book timestamp is unavailable. No DEX or funding. One shared capital pool. Universe frozen at start from public exchangeInfo/24h volume; no guarantee of profit.')
STABLES = {'USDC','USDT','FDUSD','TUSD','USDP','DAI','USDE','USD1','EURI','EUR','AEUR','PAX','USTC','BUSD','USDD'}

def get(path):
    t=time.time()
    with urllib.request.urlopen('https://api.binance.com'+path,timeout=8) as r:
        data=json.load(r)
    if time.time()-t>CONFIG['maximum_rest_s']: raise ValueError('stale_rest_response')
    return data

def save(path,data):
    tmp=path.with_suffix('.tmp')
    with tmp.open('w') as f:
        json.dump(data,f,allow_nan=False); f.flush(); os.fsync(f.fileno())
    os.replace(tmp,path)

def emit(root,kind,data):
    with (root/(kind+'.jsonl')).open('a') as f:
        f.write(json.dumps(data,allow_nan=False)+'\n'); f.flush()

def universe(info,volumes):
    vol={v['symbol']:float(v['quoteVolume']) for v in volumes}
    out={}
    for s in info['symbols']:
        if s['status']!='TRADING' or s['quoteAsset']!='USDT' or not s.get('isSpotTradingAllowed'): continue
        if s['baseAsset'] in STABLES or s['baseAsset'].endswith(('UP','DOWN','BULL','BEAR')): continue
        if vol.get(s['symbol'],0)<CONFIG['minimum_quote_volume_24h']: continue
        filters={f['filterType']:f for f in s['filters']}
        lot=filters['LOT_SIZE']; nt=filters.get('NOTIONAL',filters.get('MIN_NOTIONAL',{}))
        out[s['symbol']]={'step':lot['stepSize'],'min_qty':float(lot['minQty']),
            'max_qty':float(lot['maxQty']),'min_notional':float(nt.get('minNotional',0)),
            'max_notional':float(nt.get('maxNotional',1e100)), 'volume_24h':vol[s['symbol']]}
    return out

def qty(nominal,price,rule):
    step=Decimal(rule['step'])
    return float((Decimal(str(nominal))/Decimal(str(price))/step).to_integral_value(rounding=ROUND_DOWN)*step)

def vwap(book,side,q):
    remaining=q; total=0.
    for p,n in book['asks' if side=='BUY' else 'bids']:
        p=float(p); n=float(n)
        if not math.isfinite(p) or not math.isfinite(n) or p<=0 or n<0: raise ValueError('invalid_depth')
        take=min(remaining,n); total+=take*p; remaining-=take
        if remaining<=1e-10: return total/q*(1+CONFIG['slippage']*(1 if side=='BUY' else -1))
    raise ValueError('insufficient_depth')

def bookcheck(b):
    bid=float(b['bidPrice']); ask=float(b['askPrice'])
    if not all(math.isfinite(x) and x>0 for x in (bid,ask)) or bid>=ask: raise ValueError('invalid_book')
    mid=(bid+ask)/2
    if (ask-bid)/mid>CONFIG['max_spread']: raise ValueError('spread_too_wide')
    return mid

def valid_epoch(value):
    try:
        return isinstance(value,(int,float)) and not isinstance(value,bool) and math.isfinite(value)
    except OverflowError:
        return False

def evaluate(symbol,rows,b,rule,now,capital):
    if not valid_epoch(now): raise ValueError('invalid_evaluation_time')
    d={'symbol':symbol,'epoch':now,'action':'WAIT'}
    try: mid=bookcheck(b)
    except ValueError as ex: return dict(d,reason=str(ex))
    if not isinstance(rows,(list,tuple)):
        return dict(d,reason='invalid_history_time')
    previous=None
    for row in rows:
        if not isinstance(row,(list,tuple)) or len(row)!=2:
            return dict(d,reason='invalid_history_time')
        timestamp=row[0]
        if not valid_epoch(timestamp) or timestamp>now or (previous is not None and timestamp<previous):
            return dict(d,reason='invalid_history_time')
        previous=timestamp
    recent=[r for r in rows if now-r[0]<=CONFIG['history_s']]
    fast=[r for r in recent if now-r[0]<=CONFIG['fast_s']]
    if len(recent)<10 or recent[-1][0]-recent[0][0]<CONFIG['warmup_s'] or len(fast)<2:
        return dict(d,reason='insufficient_history',points=len(recent))
    mean=sum(r[1] for r in recent)/len(recent); quick=sum(r[1] for r in fast)/len(fast)
    q=qty(capital*CONFIG['order_share'],float(b['askPrice'])*(1+CONFIG['slippage']),rule)
    d.update(mid=mid,mean=mean,fast=quick,q=q)
    if not rule['min_qty']<=q<=rule['max_qty'] or not rule['min_notional']<=q*mid<=rule['max_notional']:
        return dict(d,reason='minimum_or_maximum_order')
    if not(mid<mean*(1-CONFIG['entry_discount']) and quick>=mean*CONFIG['fast_floor']):
        return dict(d,reason='no_initial_signal')
    estimate=q*(mean-mid)*.5-q*mid*CONFIG['conservative_roundtrip']
    return dict(d,reason='net_candidate' if estimate>0 else 'net_estimate_not_positive',estimated_net=estimate)

def buy(s,symbol,q,price,now):
    cost=q*price*(1+CONFIG['fee'])
    if s['position'] is not None: raise ValueError('position_already_open')
    if s['cash']-cost<s['capital']*CONFIG['reserve_share']-1e-9: raise ValueError('protected_reserve')
    s['cash']-=cost; s['fees']+=q*price*CONFIG['fee']
    s['position']={'symbol':symbol,'q':q,'entry':price,'cost':cost,'epoch':now,'last_mark':price}
    s['buys']+=1

def sell(s,price,now,reason):
    p=s['position']
    if p is None: raise ValueError('no_position')
    proceeds=p['q']*price*(1-CONFIG['fee'])
    pnl=proceeds-p['cost']; s['cash']+=proceeds; s['fees']+=p['q']*price*CONFIG['fee']
    s['realized_pnl']+=pnl; s['sells']+=1; s['position']=None; s['last_exit']=now
    return {'symbol':p['symbol'],'quantity':p['q'],'price':price,'pnl':pnl,'reason':reason,'epoch':now}

def summary(s):
    d={k:v for k,v in s.items() if k!='history'}
    p=s['position']; d['equity_usdt']=s['cash']+(p['q']*p['last_mark']*(1-CONFIG['fee']) if p else 0)
    d['pnl_usdt']=d['equity_usdt']-s['capital']; d['cash_benchmark_usdt']=s['capital']
    return d

def run(root,duration,interval,once=False):
    root.mkdir(parents=True,exist_ok=True)
    lock=(root/'lock').open('w'); fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    sp=root/'state.json'
    if sp.exists():
        s=json.loads(sp.read_text())
        if s['status']=='FINAL_CLOSED': return
    else:
        u=universe(get('/api/v3/exchangeInfo'),get('/api/v3/ticker/24hr'))
        if len(u)<2: raise ValueError('not_enough_eligible_symbols')
        now=time.time()
        s={'status':'STARTING','capital':1000.,'cash':1000.,'position':None,
           'config':dict(CONFIG,duration_s=duration,interval_s=interval),'universe':u,
           'started_epoch':None,'deadline':None,'frames':0,'evaluations':0,'errors':0,
           'fees':0.,'realized_pnl':0.,'buys':0,'sells':0,'last_exit':0.,
           'history':{x:[] for x in u},'reasons':{},'max_gap_s':0.,'last_frame_epoch':None,
           'peak':1000.,'max_drawdown_usdt':0.,'code_sha256':hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
           'universe_frozen_epoch':now}
        save(sp,s)
    while True:
        cycle=time.time()
        try:
            raw=get('/api/v3/ticker/bookTicker'); now=time.time()
            tape={b['symbol']:b for b in raw if b['symbol'] in s['universe']}
            if not tape: raise ValueError('empty_tape')
            if s['started_epoch'] is None: s['started_epoch']=now; s['deadline']=now+duration
            if s['last_frame_epoch']: s['max_gap_s']=max(s['max_gap_s'],now-s['last_frame_epoch'])
            s['last_frame_epoch']=now; s['frames']+=1
            emit(root,'frames',{'epoch':now,'request_epoch':cycle,'books':tape})
            candidates=[]; diagnostics=[]
            for symbol,rule in s['universe'].items():
                b=tape.get(symbol)
                if not b:
                    diagnostics.append({'symbol':symbol,'reason':'missing_quote'}); continue
                try: mid=bookcheck(b)
                except ValueError as ex:
                    diagnostics.append({'symbol':symbol,'reason':str(ex)}); continue
                h=s['history'][symbol]; h.append([now,mid]); h[:]=[r for r in h if now-r[0]<=CONFIG['history_s']]
                d=evaluate(symbol,h,b,rule,now,s['capital']); diagnostics.append(d)
                if d['reason']=='net_candidate': candidates.append(d)
            due=now>=s['deadline']
            if s['position']:
                p=s['position']; symbol=p['symbol']
                depth=get('/api/v3/depth?symbol='+symbol+'&limit=100'); execution_time=time.time()
                price=vwap(depth,'SELL',p['q']); p['last_mark']=price
                reason='deadline' if due else 'target' if price>=p['entry']*(1+CONFIG['target']) else 'stop' if price<=p['entry']*(1-CONFIG['stop']) else 'timeout' if execution_time-p['epoch']>=CONFIG['position_timeout_s'] else None
                if reason: emit(root,'events',dict(type='SELL',**sell(s,price,execution_time,reason)))
            if not due and s['position'] is None and time.time()-s['last_exit']>=CONFIG['cooldown_s']:
                verified=[]
                for d in sorted(candidates,key=lambda x:x['estimated_net'],reverse=True)[:3]:
                    try:
                        if time.time()-now>5: raise ValueError('candidate_tape_stale')
                        book=get('/api/v3/depth?symbol='+d['symbol']+'&limit=100')
                        entry=vwap(book,'BUY',d['q']); current_exit=vwap(book,'SELL',d['q'])
                        expected_exit=entry+(d['mean']-entry)*.5
                        actual_net=d['q']*(expected_exit*(1-CONFIG['fee'])-entry*(1+CONFIG['fee']))
                        conservative=d['q']*(d['mean']-entry)*.5-d['q']*entry*CONFIG['conservative_roundtrip']
                        net=min(actual_net,conservative)
                        d.update(depth_entry=entry,depth_exit=current_exit,verified_net=net)
                        if time.time()>=s['deadline']: raise ValueError('deadline_before_entry')
                        if net<=0: raise ValueError('depth_net_not_positive')
                        if s['cash']-d['q']*entry*(1+CONFIG['fee'])<s['capital']*CONFIG['reserve_share']: raise ValueError('protected_reserve')
                        if not s['universe'][d['symbol']]['min_notional']<=d['q']*entry<=s['universe'][d['symbol']]['max_notional']: raise ValueError('notional_at_execution')
                        verified.append((net,d,entry,time.time()))
                    except Exception as ex: d['depth_reason']=str(ex)
                if verified:
                    net,d,entry,at=max(verified,key=lambda x:x[0])
                    # Re-fetch selected depth so comparison latency cannot fill an old book.
                    b=get('/api/v3/depth?symbol='+d['symbol']+'&limit=100')
                    entry=vwap(b,'BUY',d['q']); at=time.time()
                    net=min(d['q']*(d['mean']-entry)*.5-d['q']*entry*CONFIG['conservative_roundtrip'], d['q']*((entry+(d['mean']-entry)*.5)*(1-CONFIG['fee'])-entry*(1+CONFIG['fee'])))
                    if at<s['deadline'] and net>0 and at-now<=20:
                        buy(s,d['symbol'],d['q'],entry,at)
                        emit(root,'events',{'type':'BUY','epoch':at,'selected':d,'position':s['position'],'final_estimated_net':net})
            for d in diagnostics:
                reason=d.get('depth_reason',d['reason']); s['reasons'][reason]=s['reasons'].get(reason,0)+1
            s['evaluations']+=len(diagnostics)
            emit(root,'decisions',{'epoch':now,'candidates':diagnostics,'position_open':s['position'] is not None,'cooldown':time.time()-s['last_exit']<CONFIG['cooldown_s'],'due':due})
            s['status']='FINAL_CLOSED' if due and s['position'] is None else 'CLOSE_PENDING' if due else 'RUNNING'
            r=summary(s); s['peak']=max(s['peak'],r['equity_usdt']); s['max_drawdown_usdt']=max(s['max_drawdown_usdt'],s['peak']-r['equity_usdt'])
            save(sp,s); save(root/'status_report.json',summary(s))
            if s['status']=='FINAL_CLOSED': save(root/'final_report.json',summary(s)); return
            print(json.dumps({'status':s['status'],'frames':s['frames'],'symbols':len(s['universe']),'buys':s['buys'],'errors':s['errors'],'deadline':s['deadline']}),flush=True)
        except Exception as ex:
            s['errors']+=1; emit(root,'errors',{'epoch':time.time(),'reason':type(ex).__name__+': '+str(ex)})
            if s['deadline'] and time.time()>=s['deadline']: s['status']='CLOSE_PENDING' if s['position'] else 'FINAL_CLOSED'
            save(sp,s); save(root/'status_report.json',summary(s))
            if s['status']=='FINAL_CLOSED': save(root/'final_report.json',summary(s)); return
            print('ERROR '+str(ex),flush=True)
        if once: return
        time.sleep(max(.1,interval-(time.time()-cycle)))

if __name__=='__main__':
    p=argparse.ArgumentParser(); p.add_argument('--root',type=Path,required=True)
    p.add_argument('--seconds',type=int,default=25200); p.add_argument('--interval',type=int,default=60); p.add_argument('--once',action='store_true')
    a=p.parse_args(); run(a.root,a.seconds,a.interval,a.once)
