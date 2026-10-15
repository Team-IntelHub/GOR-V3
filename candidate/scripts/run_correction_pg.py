"""Task04 Work coordinator verification. Own private cluster only; no TCP."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import psycopg

ROOT=Path(__file__).resolve().parents[1]
BASE=ROOT.parent
EXPECTED=Path('/var/lib/wkb-remote/gor-m105-corrections-20261011-work')
BIN=Path('/var/lib/wkb-remote/pg16/root/usr/lib/postgresql/16/bin')
SHARE=Path('/var/lib/wkb-remote/pg16/root/usr/share/postgresql/16')
PORT=55441

def main():
    if BASE!=EXPECTED or os.getuid()==0:raise SystemExit('wrong isolated path/account')
    attempt=sys.argv[1]
    if not attempt.isdigit():raise SystemExit('numeric attempt required')
    data=BASE/('data-'+attempt);sock=BASE/('socket-'+attempt)
    evidence=ROOT/'evidence/M1-05-corrections-20261011'/('attempt-'+attempt)
    os.umask(0o077);evidence.mkdir(parents=True,exist_ok=False)
    env=dict(os.environ,PYTHONDONTWRITEBYTECODE='1',PYTHONPATH=str(ROOT/'src')+':'+str(ROOT),LD_LIBRARY_PATH='/var/lib/wkb-remote/pg16/root/usr/lib/x86_64-linux-gnu')
    report={'task':'GOR-CODEX-20261011-04','implementer':'Work coordinator','commands':[],'status':'FAIL'}
    def run(args,name,check=True):
        result=subprocess.run([str(a) for a in args],cwd=ROOT,env=env,capture_output=True,text=True,timeout=55)
        (evidence/(name+'.log')).write_text(result.stdout+result.stderr)
        report['commands'].append({'name':name,'exit_code':result.returncode})
        if check and result.returncode:raise RuntimeError(name+' failed: '+(result.stdout+result.stderr)[-9000:])
        return result
    def dsn(db):return f'host={sock} port={PORT} dbname={db} user=wkb-remote'
    started=False
    try:
        data.mkdir(mode=0o700);sock.mkdir(mode=0o700)
        run([BIN/'initdb','-D',data,'-L',SHARE,'--auth-local=peer','--auth-host=reject','--no-locale','--encoding=UTF8'],'initdb')
        # Keep restart semantics private as well as the initial -o overrides.
        with (data/'postgresql.conf').open('a') as f:
            f.write(f"\nlisten_addresses = ''\nunix_socket_directories = '{sock}'\nunix_socket_permissions = 0700\nport = {PORT}\nmax_connections = 10\nshared_buffers = '16MB'\n")
        started=True
        run([BIN/'pg_ctl','-D',data,'-l',BASE/('postgres-'+attempt+'.log'),'-o',f"-c listen_addresses='' -c unix_socket_directories={sock} -c unix_socket_permissions=0700 -c port={PORT} -c max_connections=10 -c shared_buffers=16MB",'-w','-t','30','start'],'start')
        with psycopg.connect(dsn('postgres'),autocommit=True) as c:
            assert c.execute('SHOW data_directory').fetchone()[0]==str(data)
            assert c.execute('SHOW listen_addresses').fetchone()[0]==''
            report['postgres']=c.execute('SELECT version()').fetchone()[0]
            for db in ('gor_m1_05_test','gor_m105_corrections_test','gor_m105_corrections_acceptance'):c.execute('CREATE DATABASE '+db)
        env['GOR_M105_TEST_DSN']=dsn('gor_m1_05_test')
        env['GOR_M105_TEST_ALLOW_FIXTURES']='isolated-gor-m1-05-fixtures'
        env['GOR_CORRECTION_TEST_DSN']=dsn('gor_m105_corrections_test')
        env['GOR_CORRECTION_ACCEPTANCE_DSN']=dsn('gor_m105_corrections_acceptance')
        env['GOR_CORRECTION_FIXTURES']='isolated-only'
        for db in ('gor_m1_05_test','gor_m105_corrections_test','gor_m105_corrections_acceptance'):
            env['GOR_DATABASE_URL']=f'postgresql+psycopg://wkb-remote@/{db}?host={sock}&port={PORT}'
            run([sys.executable,'-B','-m','alembic','upgrade','0002_raw_observations'],db+'-0002')
            if db=='gor_m1_05_test':
                if '--corrections-only' not in sys.argv:
                    run([sys.executable,'-B','scripts/check_m1_05_candidate.py'],'baseline66')
                    run([sys.executable,'-B','scripts/reproduce_correction_collision.py'],'original-schema-collision')
            else:run([sys.executable,'-B','-m','alembic','upgrade','0003_explicit_corrections'],db+'-0003')
        run([sys.executable,'-B','-m','unittest','tests.test_correction_writer','-v'],'correction-tests')
        run([sys.executable,'-B','scripts/check_correction_acceptance.py'],'committed-concurrent-acceptance')
        report['status']='PASS'
    except Exception as exc:
        report['error']=str(exc)
    finally:
        if started:
            stop=run([BIN/'pg_ctl','-D',data,'-m','fast','-w','-t','30','stop'],'stop',False)
            status=run([BIN/'pg_ctl','-D',data,'status'],'stopped-status',False)
            report['cleanup']={'stop_exit_code':stop.returncode,'status_exit_code':status.returncode,'postmaster_pid_exists':(data/'postmaster.pid').exists(),'socket_exists':(sock/f'.s.PGSQL.{PORT}').exists(),'data_retained':str(data)}
        report['source_sha256']={str(p.relative_to(ROOT)):hashlib.sha256(p.read_bytes()).hexdigest() for folder in ('src','tests','migrations','scripts') for p in sorted((ROOT/folder).rglob('*')) if p.is_file() and '__pycache__' not in str(p)}
        (evidence/'run.json').write_text(json.dumps(report,indent=2)+'\n')
        print(json.dumps(report,indent=2),flush=True)
    return 0 if report['status']=='PASS' else 1

if __name__=='__main__':raise SystemExit(main())
