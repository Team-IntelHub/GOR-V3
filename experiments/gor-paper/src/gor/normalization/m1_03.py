"""M1-03 acceptance runner: normalize a frozen accepted M1-02 dataset.

Only INSERT/SELECT, using gor_app. No schema changes, network, orders or restarts.
An extension content hash identifies this source export separately from its base commit.
"""
import argparse
from collections import Counter
from datetime import timedelta
from hashlib import sha256
import json
from pathlib import Path
import socket

import psycopg
from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from gor.core.canonical import canonical_json
from gor.core.clock import SystemClock
from gor.normalization.bybit_spot import VERSION, POLICY, CONFIG_HASH, normalize

BASE_REVISION = '57f85a40b0cd5cb139273775105c65bf17a744ad'
INPUT_RUN = '5a2f0304-b6e6-53a0-9c7f-d620d8c6b8bb'
SOURCE_ROOT = Path(__file__).resolve().parents[3]
OUTPUT_TABLES = {'market_snapshots':'snapshot_id','klines':'kline_id','universe_snapshots':'universe_snapshot_id'}


def fingerprint(conn, table, key):
    query=sql.SQL("SELECT count(*) AS rows, encode(sha256(convert_to(COALESCE(string_agg(to_jsonb(t)::text, E'\\n' ORDER BY {}),''),'UTF8')),'hex') AS sha256 FROM {} t").format(sql.SQL(',').join(sql.Identifier(k) for k in key.split(',')),sql.Identifier(table))
    return dict(conn.execute(query).fetchone())


def insert(conn, table, record):
    key=OUTPUT_TABLES[table]
    fields=list(record)
    values=[Jsonb(v) if isinstance(v,dict) else v for v in record.values()]
    query=sql.SQL('INSERT INTO {} ({}) VALUES ({}) ON CONFLICT ({}) DO NOTHING RETURNING {}').format(
        sql.Identifier(table),sql.SQL(',').join(map(sql.Identifier,fields)),
        sql.SQL(',').join(sql.Placeholder() for _ in fields),sql.Identifier(key),sql.Identifier(key))
    added=conn.execute(query,values).fetchone() is not None
    stored=dict(conn.execute(sql.SQL('SELECT * FROM {} WHERE {}=%s').format(sql.Identifier(table),sql.Identifier(key)),(record[key],)).fetchone())
    content={k:stored[k] for k in record if k!='available_at'}
    if canonical_json(content)!=canonical_json({k:v for k,v in record.items() if k!='available_at'}):
        raise RuntimeError('NORMALIZED_ID_CONTENT_CONFLICT')
    if stored['available_at']>record['available_at']:
        raise RuntimeError('EXISTING_RECORD_NOT_YET_AVAILABLE')
    return added,stored


def convert(conn, events, clock):
    outputs=[];skips=[];new=Counter();reused=Counter()
    for e in events:
        instrument={'instrument_id':e['instrument_id'],'venue':e['_venue'],'symbol':e['_symbol'],
                    'instrument_type':e['_type'],'base_asset':e['_base'],'quote_asset':e['_quote']}
        result=normalize(e,instrument,source_response_at=e['_response_at'],processed_at=clock.now())
        if result.table is None:
            skips.append({'event_id':e['event_id'],'kind':e['event_kind'],'reason':result.reason,
                          'observation_id':e['first_observation_id'],'source_response_at':e['_response_at']})
            continue
        # Processing completion, not the earlier raw event time or request envelope time.
        result.record['available_at']=clock.now()
        added,stored=insert(conn,result.table,result.record)
        if added: new[result.table]+=1
        else: reused[result.table]+=1
        member=None
        if result.table=='universe_snapshots':
            member={'universe_snapshot_id':stored['universe_snapshot_id'],'instrument_id':e['instrument_id'],'status':'TRADING'}
            conn.execute('INSERT INTO universe_members (universe_snapshot_id,instrument_id,status) VALUES (%s,%s,%s) ON CONFLICT DO NOTHING',tuple(member.values()))
            actual=dict(conn.execute('SELECT * FROM universe_members WHERE universe_snapshot_id=%s AND instrument_id=%s',(member['universe_snapshot_id'],member['instrument_id'])).fetchone())
            if actual!=member: raise RuntimeError('UNIVERSE_MEMBER_CONFLICT')
        outputs.append({'table':result.table,'record':stored,'member':member,'event_id':e['event_id'],
                        'observation_id':e['first_observation_id'],'raw_received_at':e['received_at'],
                        'raw_available_at':e['available_at'],'content_sha256':e['content_sha256'],
                        'payload_sha256':e['_body_sha256'],'source_response_at':e['_response_at']})
    return outputs,skips,dict(new),dict(reused)


def main():
    ap=argparse.ArgumentParser();ap.add_argument('--output',required=True);args=ap.parse_args()
    folder=Path(args.output);folder.mkdir(parents=True,exist_ok=False)
    clock=SystemClock();started=clock.now()
    if (SOURCE_ROOT/'REVISION').read_text().strip()!=BASE_REVISION: raise RuntimeError('BASE_REVISION_CHANGED')
    source_files=[Path(__file__),Path(__file__).with_name('bybit_spot.py')]
    source_manifest={str(p.relative_to(SOURCE_ROOT)):sha256(p.read_bytes()).hexdigest() for p in source_files}
    extension_hash=sha256(canonical_json(source_manifest).encode()).hexdigest()
    raw_tables={'http_observations':'observation_id','raw_events':'event_id','observation_events':'observation_id,event_id','observation_parse_events':'parse_event_id'}
    # observation_events has a composite key; SQL fingerprint accepts its individual components below.
    with psycopg.connect(host='/var/lib/wkb-remote/pg16/run',port=55432,dbname='gor',user='gor_app',row_factory=dict_row) as conn:
        if conn.execute('SELECT version_num FROM alembic_version').fetchone()['version_num']!='0002_raw_observations':
            raise RuntimeError('UNEXPECTED_SCHEMA')
        def raw_fps():
            return {table:fingerprint(conn,table,key) for table,key in raw_tables.items()}
        before=raw_fps()
        events=conn.execute('''SELECT r.*,o.source_response_at AS _response_at,o.payload_sha256 AS _body_sha256,
                    i.venue AS _venue,i.symbol AS _symbol,i.instrument_type AS _type,
                    i.base_asset AS _base,i.quote_asset AS _quote
                FROM raw_events r JOIN http_observations o ON o.observation_id=r.first_observation_id
                JOIN instruments i ON i.instrument_id=r.instrument_id
                WHERE r.event_id IN (SELECT oe.event_id FROM observation_events oe JOIN http_observations ho USING(observation_id) WHERE ho.run_id=%s)
                ORDER BY r.available_at,r.event_kind,r.event_id''',(INPUT_RUN,)).fetchall()
        if len(events)!=20: raise RuntimeError('FROZEN_INPUT_COUNT_CHANGED')
        first,skips,new,reused=convert(conn,events,clock)
        conn.commit()
        second,skips2,new2,reused2=convert(conn,events,clock)
        conn.commit()
        after=raw_fps()
        hashes=[sha256(canonical_json(x).encode()).hexdigest() for x in (first,second)]
        input_by_id={e['event_id']:e for e in events}
        temporal=all(o['record']['available_at']>=max(o['raw_available_at'],o['raw_received_at']) for o in first)
        closure=all(o['source_response_at']>=o['record']['close_time']+timedelta(milliseconds=POLICY['closure_grace_ms']) and o['raw_received_at']>=o['record']['close_time']+timedelta(milliseconds=POLICY['closure_grace_ms']) for o in first if o['table']=='klines')
        source_times=all(o['record']['source_event_at']==input_by_id[o['event_id']]['source_event_at'] for o in first if o['table']=='market_snapshots')
        expected=Counter({'market_snapshots':10,'klines':4,'universe_snapshots':1})
        checks={'C1_EXPECTED_OUTPUTS':dict(Counter(o['table'] for o in first))==dict(expected),
                'C2_RAW_TRACEABILITY':all(o['event_id'] in input_by_id and o['observation_id'] is not None for o in first),
                'C3_TIME_AND_SOURCE_SEMANTICS':temporal and source_times,
                'C4_CLOSED_ONLY':closure and len(skips)==5 and all(s['reason']=='OPEN_AT_OBSERVATION' for s in skips),
                'C5_REPEAT_CONVERSION':hashes[0]==hashes[1] and sum(new2.values())==0 and sum(reused2.values())==15 and skips==skips2,
                'C6_RAW_UNCHANGED':before==after}
        report={'contract':'GOR-V3-M1-03','status':'PASS' if all(checks.values()) else 'FAIL',
                'scope':'Bybit Spot BTCUSDT; single-instrument universe; normalization of frozen M1-02 records, not full venue discovery',
                'base_revision':BASE_REVISION,'extension_source_sha256':extension_hash,'source_manifest':source_manifest,
                'schema_revision':'0002_raw_observations','normalizer_version':VERSION,'policy':POLICY,'config_hash':CONFIG_HASH,
                'host':socket.gethostname(),'role':'gor_app','input_run_id':INPUT_RUN,'started_at':started,'finished_at':clock.now(),
                'input_events':len(events),'new_outputs':new,'reused_outputs_first_pass':reused,'second_pass_new':new2,'second_pass_reused':reused2,
                'skipped':skips,'checks':checks,'normalized_manifest_hashes':hashes,'raw_fingerprints_before':before,'raw_fingerprints_after':after,
                'm1_confirmed_checks':3 if all(checks.values()) else 2,'m1_to_m2':'NOT_YET',
                'limitations':['Export overlay identified by content hash, not a new Git commit.','M1-04 through M1-07 not accepted by these subset checks.','Universe covers BTCUSDT only; cannot detect exchange-wide new listings.','Historical batch snapshots are not live-ready execution inputs.','Trust auth and PostgreSQL restart recovery remain open.']}
        (folder/'normalized_manifest.json').write_text(canonical_json({'outputs':first,'skipped':skips})+'\n')
        (folder/'normalization_report.json').write_text(canonical_json(report)+'\n')
        print(canonical_json(report))
        if report['status']!='PASS': raise SystemExit(1)


if __name__=='__main__': main()
