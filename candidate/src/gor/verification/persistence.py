"""Core-schema projection for one offline caller-request verification.

Pure projection is not an authorization boundary. Publication must recompute
through storage.verified_run with the project-bound frozen-input coordinator.
"""
from decimal import Decimal, localcontext
from hashlib import sha256
import json
from uuid import UUID
from gor.core.canonical import canonical_json
from gor.core.ids import deterministic_id
from gor.replay.safety import TABLES as OUTPUT_TABLES
from gor.verification.spot import verify_spot, _time

TABLES=('fee_schedules',)+OUTPUT_TABLES
VERSION='verified-request-publisher-0.1.0'
class VerifiedRunError(ValueError):pass


def canonical_verified_stream(rows):
    with localcontext() as ctx:
        ctx.prec=60
        return canonical_json({t:sorted(rows[t],key=canonical_json) for t in TABLES})


def build_verified_stream(frozen,*,evidence_json,expected_evidence_sha256,clock):
    with localcontext() as ctx:
        ctx.prec=60
        report_json=verify_spot(frozen,evidence_json=evidence_json,expected_evidence_sha256=expected_evidence_sha256,clock=clock)
        report=json.loads(report_json)
        try:
            obj=json.loads(evidence_json);req=obj['request'];at=_time(report['evaluated_at']);observed=_time(req['signal_observed_at'])
            for key in ('signal_id','instrument_id'):
                if str(UUID(req[key]))!=req[key]:raise VerifiedRunError('invalid request identity')
            if observed>at or req['eligibility'] not in ('EXECUTABLE_CANDIDATE','DISCOVERY_ONLY'):
                raise VerifiedRunError('request cannot be projected into a valid signal')
            selected=[v for v in frozen.selection.records if v['normalized']['instrument_id']==req['instrument_id']]
            if not selected or any(_time(v['raw']['received_at'])>observed or _time(v['effective_available_at'])>observed for v in selected):
                raise VerifiedRunError('request identity/time does not cover its frozen inputs')
            reference=report['input'];run_id=deterministic_id('detector_run',dict(version=VERSION,input=reference))
            sid=deterministic_id('signal',dict(run_id=run_id,request_signal_id=req['signal_id']))
            rows={t:[] for t in TABLES}
            rows['detector_runs']=[dict(run_id=run_id,detector_name='verified-request-adapter-NOT-DETECTOR',detector_version=VERSION,
                config_hash=expected_evidence_sha256,code_revision=VERSION,as_of=at)]
            rows['signals']=[dict(signal_id=sid,run_id=run_id,instrument_id=req['instrument_id'],observed_at=observed,
                eligibility=req['eligibility'],score=Decimal(0),direction='NONE',
                features=dict(kind='CALLER_REQUEST_NOT_DETECTED_SIGNAL',request_signal_id=req['signal_id'],input=reference),
                input_event_ids=sorted({v['normalized']['event_id'] for v in selected}),rationale='Offline explicit request; no detector or allocation acceptance')]
            state={'PASS':'VERIFIED','FAIL':'REJECTED','STALE':'EXPIRED','UNVERIFIABLE':'UNVERIFIABLE','NOT_ELIGIBLE':'NOT_ELIGIBLE'}[report['status']]
            prior=None
            for current in ('NEW','VERIFYING',state):
                rows['signal_transitions'].append(dict(transition_id=deterministic_id('signal_transition',dict(signal_id=sid,state=current,at=at)),
                    signal_id=sid,at=at,from_state=prior,to_state=current,reason_codes=report['reason_codes'] if current==state else []));prior=current
            if report['status']=='PASS':
                f=obj['fees']
                rows['fee_schedules']=[dict(fee_schedule_id=f['fee_schedule_id'],venue=f['venue'],instrument_type=f['instrument_type'],account_tier=f['account_tier'],
                    maker_bps=Decimal(f['maker_bps']),taker_bps=Decimal(f['taker_bps']),
                    withdrawal_fees=dict(withdrawal_usd=f['withdrawal_usd'],gas_usd=f['gas_usd']),effective_from=_time(f['effective_from']),
                    effective_to=_time(f['effective_to']) if f['effective_to'] else None,source_ref=f['source_ref'],source_sha256=f['source_sha256'])]
            rows['verifications']=[dict(verification_id=report['verification_id'],signal_id=sid,position_id=None,purpose='ENTRY',evaluated_at=at,status=report['status'],
                entry_quote_snapshot_id=report['entry_quote_snapshot_id'],exit_quote_snapshot_id=report['exit_quote_snapshot_id'],liquidity_snapshot_id=report['entry_quote_snapshot_id'],
                fee_schedule_id=report['fee_schedule_id'],fee_model_version='spot-explicit-taker-v1',risk_model_version=report['version'],
                expected_cost_usd=report['expected_cost_usd'],worst_case_cost_usd=report['worst_case_cost_usd'],executable_notional_usd=report['executable_notional_usd'],
                reason_codes=report['reason_codes'],assumptions=dict(scope='OFFLINE_CALLER_REQUEST_ONLY',report_json=report_json,
                    report_sha256=sha256(report_json.encode()).hexdigest(),evidence_json=evidence_json,input=reference))]
            if obj['policy']['account_type']=='paper':
                rows['verifications'][0]['assumptions'].update(scope='ISOLATED_PAPER_SIMULATION',
                    real_account_kyc='UNKNOWN',fees='ASSUMED',fx='ASSUMED',real_orders_enabled=False,
                    profile_sha256=obj['fees']['source_sha256'])
            return canonical_verified_stream(rows)
        except VerifiedRunError:raise
        except (KeyError,ValueError,TypeError,AttributeError,ArithmeticError) as exc:
            raise VerifiedRunError('verification cannot be represented faithfully in core schema') from exc
