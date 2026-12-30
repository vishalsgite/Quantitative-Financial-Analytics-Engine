"""Retain R1 proofs and deadlines, close the observer after the bounded drain, record SQL times."""
import os,sys
from pathlib import Path
here=Path(__file__).resolve().parent
old=here.parents[1]/'VYT-E2E-QFAE-13-R1/checks'
os.environ['OBSERVE_SECONDS']='32'
driver=(old/'capacity.py').read_text()
# The reference script resolves observe.py relative to __file__.
driver=driver.replace('        compare(chains,chains.size(),','        observer.query("select event_id,materialized_at from shadow_chain_observation", (org.springframework.jdbc.core.RowCallbackHandler) row -> System.out.println("SQL_WRITTEN "+row.getObject(1)+" "+row.getTimestamp(2).toInstant()));\n        compare(chains,chains.size(),')
exec(compile(driver,str(old/'capacity.py'),'exec'))
