"""Append one recomputed exit attempt to an exact persisted prefix.

Per-attempt evidence is pinned in each input manifest context and retained in
verification assumptions. It does not change project config or force recapture
of earlier attempts. The first entry is freshly captured under this version.
"""
from hashlib import sha256
import json
from pathlib import Path
import yaml
from gor.core.canonical import canonical_json
from gor.storage.input_manifest import load_manifest
from gor.storage.paper_run import _prepare_paper
from gor.storage.exit_run import ExitConflict,ExitPublicationUnknown,ExitReceipt,readback_exit_run
from gor.storage.verified_run import _read,_check_writer_inputs
from gor.storage.input_manifest import _idle
from gor.verification.frozen import verification_context
from gor.verification.persistence import TABLES
from gor.paper.exit import ExitError
from gor.paper.residual import build_residual_exit_stream
from gor.paper.strategy import build_strategy_exit_stream,validate_policy
import psycopg
from psycopg import sql
from psycopg.rows import dict_row,tuple_row
from psycopg.types.json import Jsonb

FIELDS={'evidence_json','expected_evidence_sha256','decision_key','decision_sha256','execution_key','execution_sha256'}


def exit_attempt_context(root,*,evidence_json,expected_evidence_sha256):
    if not isinstance(evidence_json,str) or len(evidence_json.encode())>1048576 or sha256(evidence_json.encode()).hexdigest()!=expected_evidence_sha256:raise ExitError('exact bounded attempt evidence required')
    obj=json.loads(evidence_json)
    if canonical_json(obj)!=evidence_json:raise ExitError('noncanonical attempt evidence')
    context=verification_context(root)
    if 'attempt-evidence.json' in context['config_hashes']:raise ExitError('reserved attempt artifact name')
    context['config_hashes']['attempt-evidence.json']=expected_evidence_sha256
    fee=obj.get('fees');fid=fee.get('fee_schedule_id') if isinstance(fee,dict) else None
    if isinstance(fid,str) and fid and fid not in context['fee_schedule_ids']:context['fee_schedule_ids'].append(fid)
    context['fee_schedule_ids'].sort()
    return context


def _strategy_policy(root,context):
    raw=(Path(root)/'config/risk.yaml').read_bytes()
    if sha256(raw).hexdigest()!=context['config_hashes']['risk.yaml']:raise ExitConflict('risk policy changed during read')
    try:policy=yaml.safe_load(raw)['exit_rules'];validate_policy(policy)
    except (KeyError,TypeError,ValueError,ArithmeticError) as exc:raise ExitError('missing or invalid project exit rules') from exc
    return policy


def strategy_attempt_context(root,*,evidence_json,expected_evidence_sha256,signals_json,expected_signals_sha256):
    context=exit_attempt_context(root,evidence_json=evidence_json,expected_evidence_sha256=expected_evidence_sha256)
    _strategy_policy(root,context)
    if not isinstance(signals_json,str) or len(signals_json.encode())>1048576 or sha256(signals_json.encode()).hexdigest()!=expected_signals_sha256 or canonical_json(json.loads(signals_json))!=signals_json:raise ExitError('exact canonical signals required')
    if 'attempt-signals.json' in context['config_hashes']:raise ExitError('reserved signals artifact name')
    context['config_hashes']['attempt-signals.json']=expected_signals_sha256
    return context


def _prepare_residual(reader,*,root,entry_params,expected_paper_sha256,expected_previous_sha256,attempts,strategy=False):
    fields=FIELDS|{'signals_json','expected_signals_sha256'} if strategy else FIELDS
    if not isinstance(attempts,list) or not 1<=len(attempts)<=64 or any(not isinstance(x,dict) or set(x)!=fields for x in attempts):raise ExitError('one to64 complete ordered attempt references required')
    entry,entry_execution,_,base=_prepare_paper(reader,root=root,**entry_params)
    if sha256(base.encode()).hexdigest()!=expected_paper_sha256:raise ExitConflict('entry hash mismatch')
    inputs=[entry,entry_execution];context=verification_context(root)
    for view in inputs:load_manifest(reader,publication_key=view.publication_key,expected_manifest_sha256=view.manifest_sha256,expected_context=context)
    config=(Path(root)/'config/execution.yaml').read_bytes()
    if sha256(config).hexdigest()!=context['config_hashes']['execution.yaml']:raise ExitConflict('execution config changed')
    model=yaml.safe_load(config);result=base;previous=None
    policy=_strategy_policy(root,context) if strategy else None
    for spec in attempts:
        extra=dict(signals_json=spec['signals_json'],expected_signals_sha256=spec['expected_signals_sha256']) if strategy else {}
        ctx=(strategy_attempt_context if strategy else exit_attempt_context)(root,evidence_json=spec['evidence_json'],expected_evidence_sha256=spec['expected_evidence_sha256'],**extra)
        if {k:v for k,v in ctx.items() if k not in ('config_hashes','fee_schedule_ids')}!={k:v for k,v in context.items() if k not in ('config_hashes','fee_schedule_ids')} or {k:v for k,v in ctx['config_hashes'].items() if k not in ('attempt-evidence.json','attempt-signals.json')}!=context['config_hashes']:raise ExitConflict('project context changed between attempts')
        decision=load_manifest(reader,publication_key=spec['decision_key'],expected_manifest_sha256=spec['decision_sha256'],expected_context=ctx)
        execution=load_manifest(reader,publication_key=spec['execution_key'],expected_manifest_sha256=spec['execution_sha256'],expected_context=ctx)
        previous=result
        if strategy:extra['policy']=policy
        result=(build_strategy_exit_stream if strategy else build_residual_exit_stream)(previous,decision,execution,evidence_json=spec['evidence_json'],expected_evidence_sha256=spec['expected_evidence_sha256'],execution_config=model,**extra)
        inputs.extend((decision,execution))
    if sha256(previous.encode()).hexdigest()!=expected_previous_sha256:raise ExitConflict('predecessor hash mismatch')
    return inputs,previous,result


def replay_residual_run(reader,**kwargs):return _prepare_residual(reader,**kwargs)[2]
readback_residual_run=readback_exit_run


def publish_residual_run(reader,writer,**kwargs):return _publish(reader,writer,False,kwargs)
def publish_strategy_run(reader,writer,**kwargs):return _publish(reader,writer,True,kwargs)
def replay_strategy_run(reader,**kwargs):return _prepare_residual(reader,strategy=True,**kwargs)[2]

def _publish(reader,writer,strategy,kwargs):
    if reader is writer:raise ExitError('separate idle reader and writer required')
    _idle(writer);inputs,base,result=_prepare_residual(reader,strategy=strategy,**kwargs)
    before=json.loads(base);after=json.loads(result)
    entry=next(v for v in before['verifications'] if v['purpose']=='ENTRY');evidence=json.loads(entry['assumptions']['evidence_json'])
    previous_ids={v['verification_id'] for v in before['verifications']}
    verification=next(v for v in after['verifications'] if v['verification_id'] not in previous_ids)
    try:
        with writer.transaction():
            with writer.cursor(row_factory=tuple_row) as cur:
                cur.execute("SELECT current_setting('transaction_isolation'),current_setting('transaction_read_only'),current_setting('synchronous_commit'),current_setting('fsync'),current_setting('full_page_writes')")
                if cur.fetchone()!=('read committed','off','on','on','on'):raise ExitError('fresh synchronous READ COMMITTED writer required')
                cur.execute('SELECT version_num FROM public.alembic_version')
                if cur.fetchone()!=('0004_input_manifests',):raise ExitError('schema mismatch')
                cur.execute(sql.SQL('LOCK TABLE {} IN EXCLUSIVE MODE').format(sql.SQL(',').join(sql.Identifier('public',t) for t in TABLES)))
                cur.execute('LOCK TABLE public.instruments,public.raw_events,public.market_snapshots,public.klines,public.input_manifests IN SHARE MODE')
            with writer.cursor(row_factory=dict_row) as cur:
                for frozen in inputs:_check_writer_inputs(cur,frozen,evidence)
                existing=_read(cur)
                if existing not in (base,result):raise ExitConflict('exact persisted predecessor or exact completed attempt required')
                created=existing==base
                if created:
                    for table in TABLES:
                        for row in after[table]:
                            if row in before[table]:continue
                            placeholders=[sql.SQL('%s::uuid[]') if k=='input_event_ids' else sql.Placeholder() for k in row]
                            cur.execute(sql.SQL('INSERT INTO public.{} ({}) VALUES ({})').format(sql.Identifier(table),sql.SQL(',').join(map(sql.Identifier,row)),sql.SQL(',').join(placeholders)),[Jsonb(v) if isinstance(v,dict) else v for v in row.values()])
                    if _read(cur)!=result:raise ExitConflict('database coercion changed residual output')
        return ExitReceipt(sha256(result.encode()).hexdigest(),verification['verification_id'],verification['status'],created)
    except (psycopg.OperationalError,psycopg.InterfaceError) as exc:raise ExitPublicationUnknown('commit outcome unresolved; fresh exact readback before retry') from exc
