"""Optional, dedicated fixture PostgreSQL process only. Never used for a shared server."""
from pathlib import Path
import os,subprocess as sp,json,re,time

def interrupt(url,work):
    root=work.parent
    bin_path=os.environ.get('QFAE_R2_ISOLATED_PG_BIN')
    if not bin_path:return
    settings=json.loads((root/'direct.json').read_bytes())
    pgdata=root/'triggerdb'
    port=settings['port']
    assert __debug__ and pgdata.resolve()==pgdata and pgdata.is_dir()
    assert re.fullmatch('[0-9]{4,5}',port)
    assert url=='jdbc:postgresql://127.0.0.1:'+port+'/qfae_chain_test'
    assert (pgdata/'PG_VERSION').read_text().strip()=='17'
    psql=[Path(bin_path)/'psql','-X','-qAt','-h','127.0.0.1','-p',port,
          '-U','postgres','-d','qfae_chain_test','-v','ON_ERROR_STOP=1','-c']
    def query(text):
        return sp.check_output([*psql,text]).decode().strip()
    def identity():
        assert pgdata.samefile(query('SHOW data_directory'))
        assert query('SHOW listen_addresses')=='127.0.0.1'
        assert query("SELECT count(*) FROM pg_stat_activity WHERE backend_type='client backend' AND pid<>pg_backend_pid()")=='0'
        assert query("SELECT string_agg(datname,',' ORDER BY datname) FROM pg_database WHERE NOT datistemplate")=='analytics_trigger_test,postgres,qfae_chain_test'
        return query('SELECT extract(epoch FROM pg_postmaster_start_time())')
    old=identity()
    start=time.monotonic()
    sp.run([Path(bin_path)/'pg_ctl','-D',pgdata,'-l',work/'pg-recovery.log',
            '-w','-m','immediate','restart'],check=True,timeout=90,
            creationflags=getattr(sp,'CREATE_NO_WINDOW',0))
    assert old!=identity()
    print('WITNESS dedicated PostgreSQL process replaced in %.3f s'%(time.monotonic()-start),flush=True)
