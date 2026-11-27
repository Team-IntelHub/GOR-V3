"""Read-only coordinator binding verifier evidence BYTES to task06 manifests.

The evidence file is a retained canonical config artifact. Its hash is stored
in the manifest; fees/risk/availability values are never read from mutable market
or account tables during replay. No canonical data or output rows are written.
"""
from pathlib import Path
import json
from hashlib import sha256
from decimal import Decimal, localcontext
import yaml
from gor.core.canonical import canonical_json
from gor.core.clock import SimulationClock
from gor.storage.input_manifest import load_manifest
from gor.storage.safety_run import runtime_context
from gor.verification.spot import verify_spot,VerificationIntegrityError,_time
from gor.paper.simulation import load_settings,bind_assumptions,PROFILE


def _project_policy(root, obj, config_hashes):
    """Do not let evidence weaken the actual pinned project constraints."""
    try:
        risk,execution,simulation=load_settings(root,config_hashes)
        if simulation is not None:bind_assumptions(obj,simulation,config_hashes[PROFILE])
        policy=obj.get('policy')
        if not isinstance(policy,dict):return  # Engine emits an explicit rejection.
        with localcontext() as ctx:
            ctx.prec=60
            capital=Decimal(risk['capital']['virtual_starting_cash_usd'])
            exact={'participation_cap':Decimal(execution['participation_cap']),
                   'slippage_band_bps':Decimal(execution['slippage_band_bps']),
                   'min_cash_reserve_usd':capital*Decimal(risk['capital']['min_cash_reserve_pct']),
                   'max_strategy_usd':capital*Decimal(risk['capital']['max_per_strategy_pct']),
                   'max_committed_usd':Decimal(risk['capital']['max_committed_usd']),
                   'max_drawdown_pct':Decimal(risk['max_drawdown_pct_nav'])}
            for key,value in exact.items():
                if not isinstance(policy.get(key),str) or Decimal(policy[key])!=value:
                    raise VerificationIntegrityError('policy disagrees with pinned project config: '+key)
        for key in ('jurisdiction','account_type','leverage'):
            if type(policy.get(key)) is not type(risk[key]) or policy[key]!=risk[key]:
                raise VerificationIntegrityError('project identity/leverage mismatch: '+key)
        venue=obj['request']['venue'];kyc=risk['kyc_level'].get(venue)
        if not isinstance(kyc,str) or not kyc.strip() or policy.get('kyc_level')!=kyc:
            raise VerificationIntegrityError('project venue KYC is unknown or mismatched')
        if execution['fill_price_source']!='orderbook_only':
            raise VerificationIntegrityError('unsupported project price model')
    except VerificationIntegrityError:raise
    except (KeyError,ValueError,TypeError,AttributeError,ArithmeticError) as exc:
        raise VerificationIntegrityError('invalid project policy binding') from exc


def verification_context(root):
    context=runtime_context(root)
    path=Path(root)/'config/verification_inputs.json'
    raw=path.read_text();obj=json.loads(raw)
    if canonical_json(obj)!=raw or context['config_hashes'].get(path.name)!=sha256(raw.encode()).hexdigest():
        raise VerificationIntegrityError('verification artifact changed or not canonical')
    _project_policy(root,obj,context['config_hashes'])
    # An explicit missing fee is a legitimate negative test/input. It never PASSes.
    fee=obj.get('fees');fee_id=fee.get('fee_schedule_id') if isinstance(fee,dict) else None
    context['fee_schedule_ids']=[fee_id] if isinstance(fee_id,str) and fee_id else []
    return context


def replay_verification(reader,*,root,publication_key,expected_manifest_sha256):
    context=verification_context(root)
    frozen=load_manifest(reader,publication_key=publication_key,expected_manifest_sha256=expected_manifest_sha256,expected_context=context)
    raw=(Path(root)/'config/verification_inputs.json').read_text()
    return verify_spot(frozen,evidence_json=raw,expected_evidence_sha256=context['config_hashes']['verification_inputs.json'],clock=SimulationClock(_time(json.loads(raw)['evaluated_at'])))
