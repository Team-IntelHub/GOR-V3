"""M1-04 REST content dedup acceptance. Live GETs plus rolled-back fixtures.

No DDL, deletes, restarts, credentials, orders or detector decisions.
Controlled HttpResult fixtures are explicitly marked and never committed.
"""
from __future__ import annotations

import argparse
from collections import Counter
from dataclasses import asdict
from datetime import timedelta
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import socket
import time
from uuid import UUID

import psycopg
from psycopg.rows import dict_row
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

from gor.collectors.bybit_spot import ENDPOINTS, HttpResult, PARSER_VERSION, fetch, parse
from gor.collectors.m1_02 import collect, c2_c3_bytes_and_hash
from gor.core.canonical import canonical_json
from gor.core.clock import SystemClock
from gor.core.ids import deterministic_id
from gor.normalization.bybit_spot import normalize
from gor.normalization.m1_03 import convert
from gor.storage.raw_ingest import insert_run, store_observation

BASE = '57f85a40b0cd5cb139273775105c65bf17a744ad'
ORIGINAL_RUN = UUID('5a2f0304-b6e6-53a0-9c7f-d620d8c6b8bb')
VERSION = 'm1-04-acceptance-1.0.0'
ROOT = Path(__file__).resolve().parents[1]
TRACKED = ('collector_runs','collector_run_results','http_observations','raw_events',
           'observation_events','observation_parse_events','market_snapshots','klines',
           'universe_snapshots','universe_members')


def states(c):
    result = {}
    for table in TRACKED:
        rows = c.execute(text('SELECT to_jsonb(t)::text FROM '+table+' t ORDER BY to_jsonb(t)::text')).scalars().all()
        result[table] = {'rows':len(rows),'sha256':sha256('\n'.join(rows).encode()).hexdigest()}
    return result


def fixture(observation, clock, body=None):
    now = clock.now(); body = bytes(observation['raw_payload']) if body is None else body
    return HttpResult(observation['endpoint'], 'fixture://M1-04/recorded/'+str(observation['observation_id']),
                      now, now, 0, 200, {'content-type':'application/json'}, body, sha256(body).hexdigest())


def output_id(record):
    return next(record[k] for k in ('snapshot_id','kline_id','universe_snapshot_id') if k in record)


def event_for_normalizer(c, event_id):
    row = dict(c.execute(text('''SELECT r.*, o.source_response_at AS _response_at,
        i.venue AS _venue, i.symbol AS _symbol, i.instrument_type AS _type,
        i.base_asset AS _base, i.quote_asset AS _quote
        FROM raw_events r JOIN http_observations o ON o.observation_id=r.first_observation_id
        JOIN instruments i ON i.instrument_id=r.instrument_id WHERE r.event_id=:e'''),{'e':event_id}).mappings().one())
    instrument = {'instrument_id':row['instrument_id'],'venue':row['_venue'],'symbol':row['_symbol'],
                  'instrument_type':row['_type'],'base_asset':row['_base'],'quote_asset':row['_quote']}
    return row, instrument


def controlled(engine, originals, clock):
    """One real PostgreSQL transaction, rolled back even if any check raises."""
    cases={}; replay=[]; event_counts=Counter(); normalized_ids=[]
    with engine.connect() as c:
        before=states(c)
        original_normalized_ids=set(str(v) for table,key in [('market_snapshots','snapshot_id'),('klines','kline_id'),('universe_snapshots','universe_snapshot_id')]
            for v in c.execute(text('SELECT '+key+' FROM '+table)).scalars().all())
        tx=c.begin_nested()
        started=clock.now(); run_id=deterministic_id('collector_run',{'test':VERSION,'started':started})
        insert_run(c,run_id=run_id,code_revision=BASE,schema_revision='0002_raw_observations',
                   host=socket.gethostname(),started_at=started,
                   config={'mode':'CONTROLLED_FIXTURE_TRANSACTION_ROLLED_BACK','base_run':str(ORIGINAL_RUN),
                           'runner_version':VERSION,'symbol':'BTCUSDT'})
        seq=0
        try:
            for observation in originals:
                res=fixture(observation,clock)
                stored=store_observation(c,run_id=run_id,seq=seq,symbol='BTCUSDT',res=res,clock=clock);seq+=1
                replay.append(asdict(stored))
                event_counts.update({'new':stored.new_events,'repeat':stored.repeat_links})
                for eid in set(stored.event_ids):
                    raw, instrument=event_for_normalizer(c,eid)
                    out=normalize(raw,instrument,source_response_at=raw['_response_at'],processed_at=clock.now())
                    if out.table is not None: normalized_ids.append(str(output_id(out.record)))
            after_replay=states(c)
            cases['C1_RECORDED_PAYLOAD_REINGEST'] = event_counts==Counter({'new':0,'repeat':40}) and len(replay)==20
            cases['C2_ORIGINAL_EVENT_CONTENT_AND_TIMES_UNCHANGED'] = before['raw_events']==after_replay['raw_events']
            cases['C3_REPEAT_NORMALIZED_IDENTITIES'] = set(normalized_ids)==original_normalized_ids and len(original_normalized_ids)==15 and all(
                before[t]==after_replay[t] for t in ('market_snapshots','klines','universe_snapshots','universe_members'))
            quote=next(o for o in originals if o['endpoint']=='tickers')
            qdoc=json.loads(bytes(quote['raw_payload']))
            qdoc['time']=int(clock.now().timestamp()*1000)
            changed_envelope=json.dumps(qdoc,indent=2).encode()
            so=store_observation(c,run_id=run_id,seq=seq,symbol='BTCUSDT',res=fixture(quote,clock,changed_envelope),clock=clock);seq+=1
            cases['C4_ENVELOPE_AND_FORMAT_EXCLUDED_FROM_EVENT_ID'] = (
                sha256(changed_envelope).hexdigest()!=quote['payload_sha256'] and so.new_events==0 and so.repeat_links==1)
            probe_source=so.event_ids[0]
            columns=c.execute(text("SELECT column_name FROM information_schema.columns WHERE table_schema='public' AND table_name='raw_events' ORDER BY ordinal_position")).scalars().all()
            probe_id=deterministic_id('raw_event',{'test':'different-id-same-content','run':run_id})
            projection=[ ':probe' if col=='event_id' else col for col in columns ]
            added=c.execute(text('INSERT INTO raw_events ('+','.join(columns)+') SELECT '+','.join(projection)+
                                 ' FROM raw_events WHERE event_id=:original ON CONFLICT DO NOTHING RETURNING event_id'),
                            {'probe':probe_id,'original':probe_source}).first()
            cases['C5_DB_CONTENT_INDEX_WITH_NULL_SOURCE_TIME'] = probe_id!=probe_source and added is None
            bar_observation=next(o for o in originals if o['endpoint']=='kline_1m')
            bdoc=json.loads(bytes(bar_observation['raw_payload']))
            bar=next(b for b in bdoc['result']['list'] if int(b[0])+61000<=int(bdoc['time']))
            old_bar=list(bar); corrected=list(bar)
            corrected[5]=format(Decimal(corrected[5])+Decimal('0.00000001'),'f')
            corrected[6]=format(Decimal(corrected[6])+Decimal('0.00000001')*Decimal(corrected[4]),'f')
            bdoc['result']['list']=[corrected]
            corrected_body=json.dumps(bdoc,separators=(',',':')).encode()
            first=store_observation(c,run_id=run_id,seq=seq,symbol='BTCUSDT',res=fixture(bar_observation,clock,corrected_body),clock=clock);seq+=1
            second=store_observation(c,run_id=run_id,seq=seq,symbol='BTCUSDT',res=fixture(bar_observation,clock,corrected_body),clock=clock);seq+=1
            old_content=next(e for e in parse('kline_1m','BTCUSDT',200,bytes(bar_observation['raw_payload'])).events if e.content['bar']==old_bar)
            old_id=deterministic_id('raw_event',{'provider':'bybit','kind':'kline','instrument':event_for_normalizer(c,first.event_ids[0])[0]['instrument_id'],'content_sha256':old_content.content_sha256})
            old_row, instrument=event_for_normalizer(c,old_id)
            corrected_row,_=event_for_normalizer(c,first.event_ids[0])
            old_norm=normalize(old_row,instrument,source_response_at=old_row['_response_at'],processed_at=clock.now())
            new_norm=normalize(corrected_row,instrument,source_response_at=corrected_row['_response_at'],processed_at=clock.now())
            cases['C6_CHANGED_CLOSED_BAR_IS_NEW_EVENT'] = (
                first.new_events==1 and first.repeat_links==0 and first.event_ids[0]!=old_id
                and old_row['payload']['bar'][0]==corrected_row['payload']['bar'][0]
                and old_row['payload']['bar']==old_bar and old_norm.table==new_norm.table=='klines'
                and output_id(old_norm.record)!=output_id(new_norm.record))
            # Persist the controlled corrected kline inside this transaction to exercise real uniqueness/FKs.
            fields=list(new_norm.record)
            values={k:canonical_json(v) if isinstance(v,dict) else v for k,v in new_norm.record.items()}
            expressions=['CAST(:'+k+' AS jsonb)' if isinstance(new_norm.record[k],dict) else ':'+k for k in fields]
            statement=text('INSERT INTO klines ('+','.join(fields)+') VALUES ('+','.join(expressions)+
                           ') ON CONFLICT DO NOTHING RETURNING kline_id')
            first_kline=c.execute(statement,values).first()
            second_kline=c.execute(statement,values).first()
            cases['C7_CORRECTION_REPEAT_NO_EXTRA_EVENT_OR_KLINE'] = (
                second.new_events==0 and second.repeat_links==1 and first.event_ids==second.event_ids
                and first_kline is not None and second_kline is None)
            details={'replayed_observations':replay,'reingest_totals':dict(event_counts),
                     'distinct_original_normalized_ids':sorted(set(normalized_ids)),
                     'before':before,'after_recorded_payload_reingest':after_replay,
                     'changed_envelope':{'observation':asdict(so),'body_sha256':sha256(changed_envelope).hexdigest()},
                     'db_index_probe':{'attempted_event_id':probe_id,'existing_event_id':probe_source,'inserted':False},
                     'controlled_correction':{'original_event_id':old_id,'first':asdict(first),'second':asdict(second),
                        'original_bar':old_bar,'corrected_bar':corrected,'body_hex':corrected_body.hex(),
                        'original_kline_id':output_id(old_norm.record),'corrected_kline_id':output_id(new_norm.record),
                        'supersedes_event_id':corrected_row['supersedes_event_id']},'checks':cases}
        finally:
            tx.rollback();c.rollback()
        after_rollback=states(c)
        cases['C8_FIXTURES_FULLY_ROLLED_BACK']=before==after_rollback
        details['after_rollback']=after_rollback
        return details


def main():
    ap=argparse.ArgumentParser();ap.add_argument('--out',required=True);a=ap.parse_args()
    folder=Path(a.out);folder.mkdir(parents=True,exist_ok=False)
    clock=SystemClock();started=clock.now();logs=[]
    def log(msg):
        line=clock.now().isoformat()+' '+msg;logs.append(line);print(line,flush=True)
    source_root=Path('/var/lib/wkb-remote/gor-m1/gor')
    assert (source_root/'REVISION').read_text().strip()==BASE
    source_paths=['src/gor/storage/raw_ingest.py','src/gor/collectors/bybit_spot.py',
                  'src/gor/collectors/m1_02.py','src/gor/normalization/bybit_spot.py',
                  'src/gor/normalization/m1_03.py','migrations/sql/0002_raw_observations.sql']
    provenance={p:sha256((source_root/p).read_bytes()).hexdigest() for p in source_paths}
    provenance['acceptance_runner.py']=sha256(Path(__file__).read_bytes()).hexdigest()
    engine=create_engine(URL.create('postgresql+psycopg',username='gor_app',database='gor',
                                   query={'host':'/var/lib/wkb-remote/pg16/run','port':'55432'}))
    with engine.connect() as c:
        assert c.execute(text('SELECT version_num FROM alembic_version')).scalar()=='0002_raw_observations'
        originals=c.execute(text('SELECT * FROM http_observations WHERE run_id=:r ORDER BY seq'),{'r':ORIGINAL_RUN}).mappings().all()
        assert len(originals)==20
        before_live=states(c)
    log('CONTROLLED_BEGIN: 20 recorded responses; all test writes will roll back')
    controls=controlled(engine,originals,clock)
    (folder/'controlled_cases.json').write_text(canonical_json(controls)+'\n')
    log('CONTROLLED_DONE '+json.dumps(controls['checks'],sort_keys=True))
    live_started=clock.now();run_id=deterministic_id('collector_run',{'runner':VERSION,'started_at':live_started,'host':socket.gethostname()})
    with engine.begin() as c:
        insert_run(c,run_id=run_id,code_revision=BASE,schema_revision='0002_raw_observations',host=socket.gethostname(),
                   started_at=live_started,config={'mode':'REAL_PUBLIC_HTTP','symbol':'BTCUSDT','polls':3,'interval_s':'1',
                   'endpoints':list(ENDPOINTS),'runner_version':VERSION,'runner_sha256':provenance['acceptance_runner.py']})
    col=collect(engine,run_id=run_id,symbol='BTCUSDT',polls=3,interval_s=1,clock=clock,log=log,fetcher=fetch,endpoints=tuple(ENDPOINTS))
    k=col['counters'];finished=clock.now()
    technical='PASS' if k['transport_failures']==k['db_write_failures']==k['parse_invalid']==0 and k['http_observations']==12 else 'FAIL'
    with engine.begin() as c:
        c.execute(text('''INSERT INTO collector_run_results (run_id,finished_at,http_attempts,http_observations,
            parse_valid,parse_invalid,parse_no_event,new_events,repeat_links,transport_failures,db_write_failures,technical_status,details)
            VALUES (:r,:f,:a,:o,:v,:i,:n,:e,:l,:t,:d,:s,CAST(:details AS jsonb))'''),
            dict(r=run_id,f=finished,a=k['http_attempts'],o=k['http_observations'],v=k['parse_valid'],i=k['parse_invalid'],
                 n=k['parse_no_event'],e=k['new_events'],l=k['repeat_links'],t=k['transport_failures'],d=k['db_write_failures'],
                 s=technical,details=canonical_json({'errors':col['errors']})))
    with engine.connect() as c:
        c2,c3,hash_rows=c2_c3_bytes_and_hash(c,run_id,col['received'])
        observations=c.execute(text('''SELECT o.observation_id,o.seq,o.endpoint,o.payload_sha256,o.received_at,o.source_response_at,
                array_agg(l.event_id ORDER BY l.event_id) AS event_ids
            FROM http_observations o JOIN observation_events l USING(observation_id)
            WHERE o.run_id=:r GROUP BY o.observation_id ORDER BY seq'''),{'r':run_id}).mappings().all()
        duplicate_groups=c.execute(text('''SELECT count(*) FROM (SELECT provider,event_kind,instrument_id,content_sha256
            FROM raw_events WHERE content_sha256 IS NOT NULL GROUP BY 1,2,3,4 HAVING count(*)>1) d''')).scalar()
        after_live_raw=states(c)
        original_rows_unchanged=all(c.execute(text('SELECT raw_payload FROM http_observations WHERE observation_id=:o'),
            {'o':o['observation_id']}).scalar()==bytes(o['raw_payload']) for o in originals)
    # Exercise the production normalizer on the union of real M1-02 and new real GET records.
    with psycopg.connect(host='/var/lib/wkb-remote/pg16/run',port=55432,dbname='gor',user='gor_app',row_factory=dict_row) as c:
        events=c.execute('''SELECT r.*,o.source_response_at AS _response_at,o.payload_sha256 AS _body_sha256,
                i.venue AS _venue,i.symbol AS _symbol,i.instrument_type AS _type,i.base_asset AS _base,i.quote_asset AS _quote
            FROM raw_events r JOIN http_observations o ON o.observation_id=r.first_observation_id
            JOIN instruments i ON i.instrument_id=r.instrument_id
            WHERE r.event_id IN (SELECT l.event_id FROM observation_events l JOIN http_observations h USING(observation_id)
                                WHERE h.run_id IN (%s,%s))
            ORDER BY r.available_at,r.event_kind,r.event_id''',(ORIGINAL_RUN,run_id)).fetchall()
        first,skips,new,reused=convert(c,events,clock);c.commit()
        second,skips2,new2,reused2=convert(c,events,clock);c.commit()
    with engine.connect() as c: after_live=states(c)
    hashes=[sha256(canonical_json(o).encode()).hexdigest() for o in (first,second)]
    checks=dict(controls['checks'])
    checks.update({
        'C9_LIVE_HTTP_ALL_ENDPOINTS':technical=='PASS' and set(o['endpoint'] for o in observations)==set(ENDPOINTS),
        'C10_LIVE_BYTES_AND_HASHES':c2['status']==c3['status']=='PASS' and original_rows_unchanged,
        'C11_LIVE_NEW_AND_REPEAT_CONTENT':k['new_events']>0 and k['repeat_links']>0 and duplicate_groups==0
            and after_live_raw['raw_events']['rows']-before_live['raw_events']['rows']==k['new_events'],
        'C12_NORMALIZED_SECOND_PASS_NO_NEW_ROWS':sum(new2.values())==0 and hashes[0]==hashes[1] and skips==skips2,
    })
    manifest={'live_run_id':run_id,'observations':[dict(o) for o in observations],
              'normalized_outputs':first,'skipped':skips}
    (folder/'dedup_manifest.json').write_text(canonical_json(manifest)+'\n')
    (folder/'hash_verification.json').write_text(json.dumps({'C2':c2,'C3':c3,'per_observation':hash_rows},indent=2,default=str)+'\n')
    report={'contract':'GOR-V3-M1-04','status':'PASS' if all(checks.values()) else 'FAIL','checks':checks,
            'started_at':started,'finished_at':clock.now(),'scope':'Bybit Spot BTCUSDT REST content-hash identity; no provider-ID adapter',
            'base_revision':BASE,'runner_version':VERSION,'source_manifest':provenance,'schema_revision':'0002_raw_observations',
            'live_run_id':run_id,'input_run_id':ORIGINAL_RUN,'live_counters':k,'live_errors':col['errors'],
            'controlled_transaction':{'committed':False,'recorded_responses':20,'new_events':controls['reingest_totals']['new'],
                                      'repeat_links':controls['reingest_totals']['repeat'],'checks':controls['checks']},
            'before':before_live,'after_live_raw':after_live_raw,'after_normalization':after_live,
            'normalization':{'new':new,'reused':reused,'second_pass_new':new2,'second_pass_reused':reused2,
                             'canonical_output_hashes':hashes,'skipped':len(skips)},'duplicate_content_groups':duplicate_groups,
            'm1_confirmed_checks':4 if all(checks.values()) else 3,'m1_to_m2':'NOT_YET',
            'limitations':['Only Bybit Spot BTCUSDT REST content-hash dedup; ING-02 provider-ID behavior not exercised.',
                'Controlled corrected candle is explicitly synthetic and rolled back; not an observed exchange correction.',
                'supersedes_event_id linkage for corrections is not implemented by this collector.',
                'Exact observation run_id/seq retry is rejected by PK; this is not a worker retry/recovery test.',
                'Economic content identity preserves numeric strings and orderbook generation metadata.',
                'Repeated content does not prove exchange source freshness.',
                'M1-05 through M1-07 remain unaccepted; no detector/decision replay was run.',
                'Database manually started with its existing data; cause of earlier smart shutdown not identified.',
                'New acceptance runner is a content-addressed source overlay, not a new Git commit.']}
    (folder/'deduplication_report.json').write_text(canonical_json(report)+'\n')
    (folder/'execution_log.txt').write_text('\n'.join(logs)+'\n')
    engine.dispose()
    print(canonical_json({'status':report['status'],'checks':checks,'live_counters':k,'normalization':report['normalization'],'live_run_id':run_id}),flush=True)
    if report['status']!='PASS':raise SystemExit(1)


if __name__=='__main__':main()
