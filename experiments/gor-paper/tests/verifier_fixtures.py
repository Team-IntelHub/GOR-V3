"""Constructed inputs, not real venue fees/eligibility or investment settings."""
from decimal import Decimal
from datetime import timedelta
from uuid import uuid5
from gor.core.canonical import canonical_json
from gor.storage.historical import select_inputs
from gor.storage.input_manifest import FrozenInputs
from tests.m1_05_fixtures import fixture, CUT, IID, NS, PRIORITIES


def book():
    row=fixture('C');row.raw['event_kind']='orderbook'
    n=row.normalized;n.update(kind='orderbook',bid=Decimal('99'),ask=Decimal('100'),bid_size=Decimal('20'),ask_size=Decimal('20'),
        depth={'bids':[['99','20'],['98.6','30']],'asks':[['100','20'],['100.4','30']]},attributes={'quote_ccy':'USDT','base_asset':'BTC'})
    return row


def evidence(at=CUT):
    b=book();sid=str(b.normalized['snapshot_id'])
    provenance=dict(available_at=(at-timedelta(seconds=1)).isoformat(),valid_until=(at+timedelta(seconds=60)).isoformat(),source_ref='synthetic:test-only',source_sha256='1'*64)
    return dict(contract='gor-spot-verification-inputs-v1',evaluated_at=at.isoformat(),
        request=dict(signal_id=str(uuid5(NS,'verifier-signal')),signal_observed_at=at.isoformat(),instrument_id=str(IID),venue='bybit',symbol='BTCUSDT',instrument_type='spot',base_asset='BTC',quote_ccy='USDT',side='BUY',eligibility='EXECUTABLE_CANDIDATE',notional_usd='100',entry_snapshot_id=sid,exit_snapshot_id=sid),
        policy=dict(version='synthetic-policy-1',quote_max_age_ms=120000,evidence_max_age_ms=120000,participation_cap='0.10',slippage_band_bps='50',max_cost_usd='5',min_cash_reserve_usd='200',max_strategy_usd='250',max_committed_usd='800',max_venue_usd='800',max_counterparty_usd='800',max_correlation_usd='500',max_loss_usd='250',max_drawdown_pct='0.10',jurisdiction='EU-BG',account_type='retail',account_tier='test-tier',kyc_level='synthetic-verified',leverage=1),
        fees=dict(**provenance,fee_schedule_id=str(uuid5(NS,'fee-fixture')),venue='bybit',instrument_type='spot',account_tier='test-tier',taker_bps='10',maker_bps='5',gas_usd='0',withdrawal_usd='0',effective_from=(at-timedelta(days=1)).isoformat(),effective_to=(at+timedelta(days=1)).isoformat()),
        fx=dict(**provenance,quote_ccy='USDT',usd_per_quote='1'),
        availability=dict(**provenance,instrument_id=str(IID),venue='bybit',jurisdiction='EU-BG',account_type='retail',account_tier='test-tier',kyc_level='synthetic-verified',allowed=True),
        risk=dict(**provenance,instrument_id=str(IID),venue='bybit',counterparty='synthetic-bybit',correlation_group='synthetic-crypto',cash_usd='1000',strategy_committed_usd='0',total_committed_usd='0',venue_committed_usd='0',counterparty_committed_usd='0',correlation_committed_usd='0',remaining_loss_budget_usd='250',drawdown_pct='0',feed_healthy=True,ledger_healthy=True,event_risk_block=False))


def frozen(rows=None):
    return FrozenInputs('test:verifier','a'*64,select_inputs([book()] if rows is None else rows,as_of=CUT,source_priorities=PRIORITIES))
