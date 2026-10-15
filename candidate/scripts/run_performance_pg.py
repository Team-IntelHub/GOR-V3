"""Create/run/stop only a fresh private task14 PostgreSQL cluster."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import psycopg

ROOT = Path(__file__).resolve().parents[1]
BASE = ROOT.parent
EXPECTED = Path('/var/lib/wkb-remote/gor-m105-performance-20261012-work')
BIN = Path('/var/lib/wkb-remote/pg16/root/usr/lib/postgresql/16/bin')
SHARE = Path('/var/lib/wkb-remote/pg16/root/usr/share/postgresql/16')
PORT = 55453


def main():
    if BASE != EXPECTED or os.getuid() == 0:
        raise SystemExit('wrong isolated path/account')
    attempt = sys.argv[1]
    if not attempt.isdigit():
        raise SystemExit('numeric attempt required')
    data, sock = BASE/('data-'+attempt), BASE/('socket-'+attempt)
    evidence = ROOT/'evidence/M1-05-performance-20261012'/('attempt-'+attempt)
    os.umask(0o077)
    evidence.mkdir(parents=True, exist_ok=False)
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE='1',
               PYTHONPATH=str(ROOT/'src')+':'+str(ROOT),
               LD_LIBRARY_PATH='/var/lib/wkb-remote/pg16/root/usr/lib/x86_64-linux-gnu')
    report = {'task':'GOR-CODEX-20261012-14','commands':[], 'execution':'ERROR',
              'acceptance':'UNKNOWN', 'cleanup':None}

    def run(args, name, check=True):
        r = subprocess.run([str(a) for a in args], cwd=ROOT, env=env,
                           capture_output=True, text=True, timeout=55)
        (evidence/(name+'.log')).write_text(r.stdout+r.stderr)
        report['commands'].append({'name':name,'exit_code':r.returncode})
        if check and r.returncode:
            raise RuntimeError(name+' failed: '+(r.stdout+r.stderr)[-3000:])
        return r

    started = False
    try:
        data.mkdir(mode=0o700); sock.mkdir(mode=0o700)
        run([BIN/'initdb','-D',data,'-L',SHARE,'--auth-local=peer','--auth-host=reject','--no-locale','--encoding=UTF8'],'initdb')
        with (data/'postgresql.conf').open('a') as f:
            f.write(f"\nlisten_addresses = ''\nunix_socket_directories = '{sock}'\nunix_socket_permissions = 0700\nport = {PORT}\nmax_connections = 10\nshared_buffers = '16MB'\nfsync = on\nsynchronous_commit = on\nfull_page_writes = on\n")
        started = True
        run([BIN/'pg_ctl','-D',data,'-l',BASE/('postgres-'+attempt+'.log'),'-w','-t','30','start'],'start')
        dsn = f'host={sock} port={PORT} user=wkb-remote'
        with psycopg.connect(dsn+' dbname=postgres', autocommit=True) as c:
            assert c.execute('SHOW data_directory').fetchone()[0] == str(data)
            assert c.execute('SHOW listen_addresses').fetchone()[0] == ''
            report['postgres'] = c.execute('SELECT version()').fetchone()[0]
            c.execute('CREATE DATABASE gor_performance_test')
        env['GOR_DATABASE_URL'] = f'postgresql+psycopg://wkb-remote@/gor_performance_test?host={sock}&port={PORT}'
        env['GOR_PERFORMANCE_DSN'] = dsn+' dbname=gor_performance_test'
        env['GOR_PERFORMANCE_EVIDENCE'] = str(evidence)
        run([sys.executable,'-B','-m','alembic','upgrade','0004_input_manifests'],'migrations')
        run([sys.executable,'-B','-m','unittest','tests.test_spot_verifier','tests.test_verified_run','tests.test_paper_entry','tests.test_paper_exit','tests.test_residual_exit','tests.test_strategy_portfolio','tests.test_performance','-v'],'unit-tests')
        run([sys.executable,'-B','-m','pytest','-q'],'full-pytest')
        r = run([sys.executable,'-B','scripts/check_performance_acceptance.py'],'performance-tests',False)
        results = json.loads((evidence/'performance-results.json').read_text())
        assert results['status']=='PASS'
        assert r.returncode == 0
        report['execution'] = 'COMPLETED'
        report['acceptance'] = results['status']
        report['totals'] = {'PASS':results['total'],'FAIL':0,'SKIP':results['skipped']}
    except Exception as exc:
        report['error'] = str(exc)
    finally:
        if started:
            stop = run([BIN/'pg_ctl','-D',data,'-m','fast','-w','-t','30','stop'],'stop',False)
            status = run([BIN/'pg_ctl','-D',data,'status'],'stopped-status',False)
            report['cleanup'] = dict(stop_exit_code=stop.returncode, status_exit_code=status.returncode,
                                    postmaster_pid_exists=(data/'postmaster.pid').exists(),
                                    socket_exists=(sock/f'.s.PGSQL.{PORT}').exists(), data_retained=str(data))
            (evidence/'postgres.log').write_bytes((BASE/('postgres-'+attempt+'.log')).read_bytes())
        report['source_sha256'] = {str(p.relative_to(ROOT)):hashlib.sha256(p.read_bytes()).hexdigest()
            for folder in ('src','tests','migrations','scripts') for p in sorted((ROOT/folder).rglob('*'))
            if p.is_file() and '__pycache__' not in str(p)}
        (evidence/'run.json').write_text(json.dumps(report, indent=2)+'\n')
        print(json.dumps(report, indent=2), flush=True)
    if report['execution']!='COMPLETED': return 2
    if not report['cleanup'] or report['cleanup']['status_exit_code']!=3: return 2
    return 1 if report['acceptance']=='FAIL' else 0


if __name__=='__main__':raise SystemExit(main())
