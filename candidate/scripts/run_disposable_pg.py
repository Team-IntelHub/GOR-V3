"""Task03 only: execute as existing wkb-remote account on the authorized VPS.

Creates a new data directory beside this transferred candidate, never reuses data,
never enables TCP, and stops its own cluster in finally. No installations/grants.
"""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

import psycopg

ROOT = Path(__file__).resolve().parents[1]
BASE = ROOT.parent
EXPECTED = Path('/var/lib/wkb-remote/gor-m105-test-6234eb29')
BIN = Path('/var/lib/wkb-remote/pg16/root/usr/lib/postgresql/16/bin')
SHARE = Path('/var/lib/wkb-remote/pg16/root/usr/share/postgresql/16')
EVIDENCE = ROOT / 'evidence/M1-05-pg-20261011'
DATA, SOCKET = BASE / 'data-02', BASE / 'socket-02'
PORT = 55439


def main():
    if BASE != EXPECTED or os.getuid() == 0:
        raise SystemExit('Wrong isolated path or execution account')
    os.umask(0o077)
    EVIDENCE.mkdir(exist_ok=True)
    report = {'task_id': 'GOR-CODEX-20261011-03', 'commands': [], 'test_exit_code': None}
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE='1',
               LD_LIBRARY_PATH='/var/lib/wkb-remote/pg16/root/usr/lib/x86_64-linux-gnu')

    def run(args, name, *, check=True):
        result = subprocess.run([str(a) for a in args], cwd=ROOT, env=env,
                                capture_output=True, text=True, timeout=55)
        (EVIDENCE / (name + '.log')).write_text(result.stdout + result.stderr)
        report['commands'].append({'argv': [str(a) for a in args], 'log': name + '.log', 'exit_code': result.returncode})
        if check and result.returncode:
            raise RuntimeError(name + ' failed; see log')
        return result

    started = False
    try:
        DATA.mkdir(exist_ok=False, mode=0o700)
        SOCKET.mkdir(exist_ok=False, mode=0o700)
        run([BIN/'initdb', '-D', DATA, '-L', SHARE, '--auth-local=peer', '--auth-host=reject',
             '--no-locale', '--encoding=UTF8'], 'initdb')
        options = f"-c listen_addresses='' -c unix_socket_directories={SOCKET} -c unix_socket_permissions=0700 -c port={PORT} -c max_connections=10 -c shared_buffers=16MB"
        started = True  # also attempt cleanup if startup partly fails
        run([BIN/'pg_ctl', '-D', DATA, '-l', BASE/'postgres.log', '-o', options, '-w', '-t', '30', 'start'], 'start')
        connection = {'host': str(SOCKET), 'port': PORT, 'user': 'wkb-remote', 'connect_timeout': 5}
        with psycopg.connect(**connection, dbname='postgres', autocommit=True) as conn:
            assert conn.execute('SHOW data_directory').fetchone()[0] == str(DATA)
            assert conn.execute('SHOW listen_addresses').fetchone()[0] == ''
            conn.execute('CREATE DATABASE gor_m1_05_test')
        env['GOR_DATABASE_URL'] = f'postgresql+psycopg://wkb-remote@/gor_m1_05_test?host={SOCKET}&port={PORT}'
        env['GOR_M105_TEST_DSN'] = f'host={SOCKET} port={PORT} dbname=gor_m1_05_test user=wkb-remote'
        env['GOR_M105_TEST_ALLOW_FIXTURES'] = 'isolated-gor-m1-05-fixtures'
        run([sys.executable, '-B', '-m', 'alembic', 'upgrade', 'head'], 'migrations')
        report['migration_sha256'] = {n: hashlib.sha256((ROOT/'migrations/sql'/n).read_bytes()).hexdigest()
                                      for n in ('0001_core_v1_1.sql', '0002_raw_observations.sql')}
        with psycopg.connect(**connection, dbname='gor_m1_05_test') as conn:
            report['identity'] = dict(zip(['database','user','server_version','schema_version','data_directory','listen_addresses'],
                conn.execute("SELECT current_database(),current_user,version(),(SELECT version_num FROM alembic_version),current_setting('data_directory'),current_setting('listen_addresses')").fetchone()))
            report['psycopg_version'] = psycopg.__version__
        result = run([sys.executable, '-B', 'scripts/check_m1_05_candidate.py'], 'tests', check=False)
        report['test_exit_code'] = result.returncode
        with psycopg.connect(**connection, dbname='gor_m1_05_test') as conn:
            tables = [r[0] for r in conn.execute("SELECT tablename FROM pg_tables WHERE schemaname='public' ORDER BY tablename").fetchall()]
            report['remaining_rows'] = {name: conn.execute(psycopg.sql.SQL('SELECT count(*) FROM public.{}').format(psycopg.sql.Identifier(name))).fetchone()[0] for name in tables}
            assert all(v == 0 for k,v in report['remaining_rows'].items() if k != 'alembic_version')
        return result.returncode
    finally:
        if started:
            stopped = run([BIN/'pg_ctl', '-D', DATA, '-m', 'fast', '-w', '-t', '30', 'stop'], 'stop', check=False)
            status = run([BIN/'pg_ctl', '-D', DATA, 'status'], 'stopped-status', check=False)
            report['cleanup'] = {'stop_exit_code': stopped.returncode, 'status_exit_code': status.returncode,
                                 'postmaster_pid_exists': (DATA/'postmaster.pid').exists(),
                                 'socket_exists': (SOCKET/f'.s.PGSQL.{PORT}').exists(),
                                 'retained_data_directory': str(DATA)}
        (EVIDENCE/'cluster-run.json').write_text(json.dumps(report, indent=2)+'\n')
        print(json.dumps(report, indent=2), flush=True)


if __name__ == '__main__':
    raise SystemExit(main())
