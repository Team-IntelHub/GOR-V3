"""Read-only performance replay from actual persisted strategy head and frozen marks."""
from copy import deepcopy
from hashlib import sha256
from pathlib import Path
import json
import yaml
from gor.core.canonical import canonical_json
from gor.paper.exit import ExitError
from gor.paper.portfolio import portfolio_report
from gor.paper.performance import start_btc_hold,mark_btc_hold,performance_history,validate_policy
from gor.storage.input_manifest import load_manifest
from gor.storage.paper_run import replay_paper_run
from gor.storage.residual_run import replay_strategy_run,readback_residual_run,FIELDS
from gor.verification.frozen import verification_context
from gor.verification.spot import _time

REF_FIELDS={'evidence_json','expected_evidence_sha256','publication_key','manifest_sha256'}
POINT_FIELDS=REF_FIELDS|{'attempt_count','expected_stream_sha256'}

def _context(context,raw,digest):
    if not isinstance(raw,str) or len(raw.encode())>2097152 or sha256(raw.encode()).hexdigest()!=digest:raise ExitError('performance input digest mismatch')
    obj=json.loads(raw)
    if canonical_json(obj)!=raw:raise ExitError('canonical performance evidence required')
    ctx=deepcopy(context)
    if 'performance-inputs.json' in ctx['config_hashes']:raise ExitError('reserved performance artifact name')
    ctx['config_hashes']['performance-inputs.json']=digest
    sources=[obj] if obj.get('contract')=='gor-btc-reference-inputs-v1' else [obj.get('portfolio'),obj.get('btc')]
    for source in sources:
        fee=source.get('fees') if isinstance(source,dict) else None
        fid=fee.get('fee_schedule_id') if isinstance(fee,dict) else None
        if isinstance(fid,str) and fid and fid not in ctx['fee_schedule_ids']:ctx['fee_schedule_ids'].append(fid)
    ctx['fee_schedule_ids'].sort()
    return ctx

def performance_context(root,*,evidence_json,expected_evidence_sha256):
    return _context(verification_context(root),evidence_json,expected_evidence_sha256)

def _bind_strategy_inputs(reader,context,entry_params,attempts):
    # Bind every replay dependency to the same initial project context. A final
    # disk comparison alone misses A->B->A changes during nested replay calls.
    for key,digest in [('publication_key','expected_manifest_sha256'),('execution_key','expected_execution_sha256')]:
        load_manifest(reader,publication_key=entry_params[key],expected_manifest_sha256=entry_params[digest],expected_context=context)
    for spec in attempts:
        if not isinstance(spec,dict) or set(spec)!=FIELDS|{'signals_json','expected_signals_sha256'}:raise ExitError('complete strategy attempt required')
        ctx=deepcopy(context)
        for field,digest,artifact in [('evidence_json','expected_evidence_sha256','attempt-evidence.json'),('signals_json','expected_signals_sha256','attempt-signals.json')]:
            raw=spec[field]
            if not isinstance(raw,str) or len(raw.encode())>1048576 or sha256(raw.encode()).hexdigest()!=spec[digest] or canonical_json(json.loads(raw))!=raw:raise ExitError('exact canonical strategy input required')
            if artifact in ctx['config_hashes']:raise ExitError('reserved strategy artifact name')
            ctx['config_hashes'][artifact]=spec[digest]
        fee=json.loads(spec['evidence_json']).get('fees');fid=fee.get('fee_schedule_id') if isinstance(fee,dict) else None
        if isinstance(fid,str) and fid and fid not in ctx['fee_schedule_ids']:ctx['fee_schedule_ids'].append(fid)
        ctx['fee_schedule_ids'].sort()
        for key,digest in [('decision_key','decision_sha256'),('execution_key','execution_sha256')]:
            load_manifest(reader,publication_key=spec[key],expected_manifest_sha256=spec[digest],expected_context=ctx)

def replay_performance_run(reader,*,root,entry_params,expected_paper_sha256,attempts,benchmark_start,points):
    if not isinstance(attempts,list) or len(attempts)>64:raise ExitError('bounded ordered attempts required')
    if not isinstance(benchmark_start,dict) or set(benchmark_start)!=REF_FIELDS:raise ExitError('complete benchmark start reference required')
    if not isinstance(points,list) or not 1<=len(points)<=4096 or any(not isinstance(p,dict) or set(p)!=POINT_FIELDS for p in points):raise ExitError('complete bounded checkpoint references required')
    context=verification_context(root);raw=(Path(root)/'config/evaluation.yaml').read_bytes()
    if sha256(raw).hexdigest()!=context['config_hashes']['evaluation.yaml']:raise ExitError('evaluation policy changed during read')
    config=yaml.safe_load(raw);policy=config['btc_hold_model'];validate_policy(policy)
    if config.get('frozen') is not False:raise ExitError('edge evaluation protocol not implemented')
    _bind_strategy_inputs(reader,context,entry_params,attempts)
    base=replay_paper_run(reader,root=root,**entry_params)
    if sha256(base.encode()).hexdigest()!=expected_paper_sha256:raise ExitError('paper entry identity mismatch')
    streams=[base];times=[]
    for i in range(len(attempts)):
        result=replay_strategy_run(reader,root=root,entry_params=entry_params,expected_paper_sha256=expected_paper_sha256,expected_previous_sha256=sha256(streams[-1].encode()).hexdigest(),attempts=attempts[:i+1])
        times.append(max(_time(v['evaluated_at']) for v in json.loads(result)['verifications'] if v['purpose']=='EXIT'));streams.append(result)
    # The proposed history must belong to the actual committed head, not an imagined run.
    readback_residual_run(reader,expected_stream_sha256=sha256(streams[-1].encode()).hexdigest())
    def load(ref):
        return load_manifest(reader,publication_key=ref['publication_key'],expected_manifest_sha256=ref['manifest_sha256'],expected_context=_context(context,ref['evidence_json'],ref['expected_evidence_sha256']))
    initial=load(benchmark_start)
    state=start_btc_hold(base,initial,evidence_json=benchmark_start['evidence_json'],expected_evidence_sha256=benchmark_start['expected_evidence_sha256'],policy=policy)
    pairs=[]
    for p in points:
        n=p['attempt_count']
        if type(n) is not int or not 0<=n<len(streams):raise ExitError('invalid checkpoint prefix')
        if sha256(streams[n].encode()).hexdigest()!=p['expected_stream_sha256']:raise ExitError('checkpoint stream mismatch')
        obj=json.loads(p['evidence_json'])
        if set(obj)!= {'portfolio','btc'}:raise ExitError('portfolio and independent benchmark evidence required')
        at=_time(obj['portfolio']['evaluated_at'])
        if n!=sum(t<=at for t in times):raise ExitError('checkpoint omits an already available strategy decision')
        frozen=load(p)
        portfolio=portfolio_report(streams[n],frozen,evidence_json=canonical_json(obj['portfolio']))
        btcraw=canonical_json(obj['btc']);btc=mark_btc_hold(state,frozen,evidence_json=btcraw,expected_evidence_sha256=sha256(btcraw.encode()).hexdigest(),expected_state_sha256=sha256(state.encode()).hexdigest(),policy=policy)
        pairs.append((portfolio,btc))
    if verification_context(root)!=context:raise ExitError('project context changed during performance replay')
    return performance_history(pairs)
