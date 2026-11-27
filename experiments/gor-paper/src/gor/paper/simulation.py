"""Explicit isolated-paper policy. No venue credentials or order transport.

The optional canonical artifact is pinned in every input manifest. Real risk
configuration remains unchanged. SIMULATED_NO_ACCOUNT is not a KYC assertion.
"""
from copy import deepcopy
from contextlib import contextmanager
from datetime import timedelta
from decimal import Decimal, localcontext
from hashlib import sha256
import json
from pathlib import Path
import yaml
from gor.core.canonical import canonical_json
from gor.core.ids import deterministic_id
from gor.core.clock import ensure_utc
from gor.core.instruments import instrument
from gor.verification.spot import VerificationIntegrityError, _number

PROFILE = 'paper_simulation.json'
DEFAULT_PROFILE = dict(contract='gor-isolated-paper-profile-v1', mode='PAPER_ONLY',
    real_orders_enabled=False, real_account_kyc='UNKNOWN', venue='binance',
    symbol='BTCUSDT', initial_cash_usd='500', fee_source='ASSUMPTION',
    taker_bps='10', maker_bps='10', fx_source='ASSUMPTION', usd_per_usdt='1',
    quote_max_age_ms=5000, evidence_max_age_ms=120000, max_cost_usd='5')


@contextmanager
def preserve_run_config(root):
    """Parent-owned restoration also runs when a probe subprocess is killed.

    Caller must own this isolated root exclusively. Does not promise recovery
    from a killed parent/host; no production directory should use this helper.
    """
    paths=[Path(root)/'config'/name for name in (PROFILE,'verification_inputs.json')]
    before={p:p.read_bytes() if p.exists() else None for p in paths}
    try:yield
    finally:
        for p,raw in before.items():
            if raw is None:p.unlink(missing_ok=True)
            else:p.write_bytes(raw)
        if any((p.read_bytes() if p.exists() else None)!=raw for p,raw in before.items()):
            raise VerificationIntegrityError('simulation artifact restoration failed')


def load_settings(root, hashes):
    """Parse only exact hash-checked bytes; fail on unpinned profile appearance."""
    try:
        def read(name):
            raw=(Path(root)/'config'/name).read_bytes()
            if sha256(raw).hexdigest()!=hashes[name]:
                raise VerificationIntegrityError('project policy changed during read: '+name)
            return raw
        risk=yaml.safe_load(read('risk.yaml'));execution=yaml.safe_load(read('execution.yaml'))
        path=Path(root)/'config'/PROFILE
        if path.exists() != (PROFILE in hashes):
            raise VerificationIntegrityError('unpinned simulation profile appearance/removal')
        if PROFILE not in hashes:return risk,execution,None
        raw=read(PROFILE).decode();p=json.loads(raw)
        if canonical_json(p)!=raw or set(p)!=set(DEFAULT_PROFILE):
            raise VerificationIntegrityError('exact canonical simulation profile required')
        for key in ('contract','mode','real_orders_enabled','real_account_kyc','venue','fee_source','fx_source','quote_max_age_ms','evidence_max_age_ms'):
            if type(p[key]) is not type(DEFAULT_PROFILE[key]) or p[key]!=DEFAULT_PROFILE[key]:
                raise VerificationIntegrityError('unsupported simulation profile: '+key)
        instrument(p['symbol'])
        with localcontext() as ctx:
            ctx.prec=60
            cash=_number(p['initial_cash_usd'],positive=True)
            if cash!=500 or max(_number(p['taker_bps']),_number(p['maker_bps']))>10000:
                raise VerificationIntegrityError('unsupported paper capital/fees')
            _number(p['usd_per_usdt'],positive=True);_number(p['max_cost_usd'])
            reserve=_number(str(risk['capital']['min_cash_reserve_pct']))
            strategy=_number(str(risk['capital']['max_per_strategy_pct']))
            if reserve>1 or strategy>1 or cash>_number(str(risk['capital']['virtual_starting_cash_usd'])):
                raise VerificationIntegrityError('paper profile cannot weaken capital limits')
            risk=deepcopy(risk)
            risk['capital']['virtual_starting_cash_usd']=p['initial_cash_usd']
            risk['capital']['max_committed_usd']=str(min(_number(str(risk['capital']['max_committed_usd'])),cash*(1-reserve)))
        risk['account_type']='paper';risk['kyc_level']={'binance':'SIMULATED_NO_ACCOUNT'}
        return risk,execution,p
    except VerificationIntegrityError:raise
    except Exception as exc:
        raise VerificationIntegrityError('invalid pinned simulation/project settings') from exc


def bind_assumptions(obj, profile, profile_hash):
    """Bind economic assumptions as well as the paper identity to their artifact."""
    try:
        req=obj['request'];p=obj['policy'];fee=obj['fees'];fx=obj['fx'];a=obj['availability'];risk=obj['risk']
        identity=instrument(profile['symbol'])
        checks=[req['venue']==profile['venue'],req['symbol']==profile['symbol'],
            req['instrument_type']=='spot',req['base_asset']==identity['base_asset'],req['quote_ccy']==identity['quote_asset'],
            p['account_type']=='paper',p['kyc_level']=='SIMULATED_NO_ACCOUNT',
            p['account_tier']=='SIMULATED',a['account_type']=='paper',
            a['kyc_level']=='SIMULATED_NO_ACCOUNT',a['allowed'] is True,
            p['quote_max_age_ms']==profile['quote_max_age_ms'],
            p['evidence_max_age_ms']==profile['evidence_max_age_ms']]
        for value,expected in [(fee['taker_bps'],profile['taker_bps']),
                (fee['maker_bps'],profile['maker_bps']),(fee['gas_usd'],'0'),
                (fee['withdrawal_usd'],'0'),(fx['usd_per_quote'],profile['usd_per_usdt']),
                (risk['cash_usd'],profile['initial_cash_usd']),(p['max_cost_usd'],profile['max_cost_usd'])]:
            checks.append(_number(value)==_number(expected))
        for evidence in (fee,fx,a,risk):
            checks.extend([evidence['source_ref']=='paper-assumption:'+profile_hash,
                           evidence['source_sha256']==profile_hash])
        if not all(checks):raise VerificationIntegrityError('evidence disagrees with pinned paper assumptions')
    except VerificationIntegrityError:raise
    except Exception as exc:raise VerificationIntegrityError('invalid paper assumption binding') from exc


def entry_evidence(root, hashes, snapshot, *, at, notional_usd):
    """Caller-request smoke probe, not a detected profitable trading signal."""
    with localcontext() as ctx:
        ctx.prec=60
        risk,execution,profile=load_settings(root,hashes)
        if profile is None:raise VerificationIntegrityError('explicit simulation profile required')
        at=ensure_utc(at);cash=Decimal(profile['initial_cash_usd'])
        _number(notional_usd,positive=True)
        digest=hashes[PROFILE];cap=risk['capital'];iid=str(snapshot['instrument_id']);sid=str(snapshot['snapshot_id'])
        identity=instrument(profile['symbol'])
        expected_iid=str(deterministic_id('instrument',dict(venue=identity['venue'],symbol=identity['symbol'],type=identity['instrument_type'])))
        if iid!=expected_iid:raise VerificationIntegrityError('paper snapshot instrument mismatch')
        provenance=dict(available_at=at,valid_until=at+timedelta(seconds=120),
                        source_ref='paper-assumption:'+digest,source_sha256=digest)
        tier='SIMULATED';kyc='SIMULATED_NO_ACCOUNT'
        maximum=cash*Decimal(cap['max_per_strategy_pct'])
        obj=dict(contract='gor-spot-verification-inputs-v1',evaluated_at=at,
            request=dict(signal_id=str(deterministic_id('signal',dict(profile=digest,snapshot=sid,at=at,notional=notional_usd))),
                signal_observed_at=at,instrument_id=iid,venue=identity['venue'],symbol=identity['symbol'],
                instrument_type=identity['instrument_type'],base_asset=identity['base_asset'],quote_ccy=identity['quote_asset'],side='BUY',
                eligibility='EXECUTABLE_CANDIDATE',notional_usd=notional_usd,entry_snapshot_id=sid,exit_snapshot_id=sid),
            policy=dict(version='isolated-paper-policy-v1',quote_max_age_ms=profile['quote_max_age_ms'],
                evidence_max_age_ms=profile['evidence_max_age_ms'],participation_cap=str(execution['participation_cap']),
                slippage_band_bps=str(execution['slippage_band_bps']),max_cost_usd=profile['max_cost_usd'],
                min_cash_reserve_usd=cash*Decimal(cap['min_cash_reserve_pct']),max_strategy_usd=maximum,
                max_committed_usd=cap['max_committed_usd'],max_venue_usd=maximum,max_counterparty_usd=maximum,
                max_correlation_usd=maximum,max_loss_usd=maximum,max_drawdown_pct=str(risk['max_drawdown_pct_nav']),
                jurisdiction=risk['jurisdiction'],account_type='paper',account_tier=tier,kyc_level=kyc,leverage=1),
            fees=dict(**provenance,fee_schedule_id=str(deterministic_id('fee_schedule',dict(profile=digest,at=at))),
                venue='binance',instrument_type='spot',account_tier=tier,taker_bps=profile['taker_bps'],
                maker_bps=profile['maker_bps'],gas_usd='0',withdrawal_usd='0',effective_from=at,effective_to=at+timedelta(seconds=120)),
            fx=dict(**provenance,quote_ccy='USDT',usd_per_quote=profile['usd_per_usdt']),
            availability=dict(**provenance,instrument_id=iid,venue='binance',jurisdiction=risk['jurisdiction'],
                account_type='paper',account_tier=tier,kyc_level=kyc,allowed=True),
            risk=dict(**provenance,instrument_id=iid,venue='binance',counterparty='SIMULATED-binance',
                correlation_group='SIMULATED-crypto',cash_usd=profile['initial_cash_usd'],strategy_committed_usd='0',
                total_committed_usd='0',venue_committed_usd='0',counterparty_committed_usd='0',correlation_committed_usd='0',
                remaining_loss_budget_usd=maximum,drawdown_pct='0',feed_healthy=True,ledger_healthy=True,event_risk_block=False))
        return json.loads(canonical_json(obj))
