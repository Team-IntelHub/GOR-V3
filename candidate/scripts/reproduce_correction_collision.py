"""Reproduce original 0002 content-identity collision, then roll back all fixtures."""
import json
import os
import sys
from pathlib import Path
from datetime import timedelta
from uuid import uuid4
import psycopg
from psycopg.rows import dict_row

ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT/'src'),str(ROOT)]
from tests.test_correction_writer import CorrectionTests,insert_record,response
from tests.m1_05_fixtures import CUT
from gor.core.ids import deterministic_id
from gor.collectors.bybit_spot import parse

with psycopg.connect(os.environ['GOR_M105_TEST_DSN'],row_factory=dict_row) as c:
    assert c.execute('SELECT current_database() AS db').fetchone()['db']=='gor_m1_05_test'
    assert c.execute('SELECT version_num FROM alembic_version').fetchone()['version_num']=='0002_raw_observations'
    f=CorrectionTests();f.conn=c
    f.iid=deterministic_id('instrument',{'venue':'bybit','symbol':'BTCUSDT','type':'spot'})
    c.execute("INSERT INTO instruments(instrument_id,venue,symbol,instrument_type,base_asset,quote_asset) VALUES (%s,'bybit','BTCUSDT','spot','BTC','USDT')",(f.iid,))
    parent=f.root()
    raw=c.execute('SELECT * FROM raw_events WHERE event_id=%s',(parent,)).fetchone()
    collision=None
    for minute,value in ((1,12),(2,10)):
        ev=parse('tickers','BTCUSDT',200,response(value,minute=minute).body).events[0]
        raw.update(event_id=uuid4(),supersedes_event_id=parent,received_at=CUT+timedelta(minutes=minute),available_at=CUT+timedelta(minutes=minute),payload=json.loads(ev.content_json),payload_sha256=ev.content_sha256,content_sha256=ev.content_sha256)
        try:
            with c.transaction():insert_record(c,'raw_events',raw)
        except psycopg.errors.UniqueViolation as exc:
            assert minute==2
            collision=exc.diag.constraint_name
        parent=raw['event_id']
    assert collision is not None,'Expected original schema collision was not reproduced'
    c.rollback()
    print(json.dumps({'status':'EXPECTED_FAILURE_REPRODUCED','schema':'0002_raw_observations','scenario':'10 -> 12 -> 10 distinct event IDs','constraint':collision,'fixtures':'rolled back'}))
