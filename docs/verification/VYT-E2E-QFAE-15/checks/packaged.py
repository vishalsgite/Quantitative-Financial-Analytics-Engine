"""Reuse disposable SQL and packaged publisher bootstrapping. Run with a NEW directory."""
from pathlib import Path
import sys
here=Path(__file__).resolve().parent
old=here.parents[1]/'VYT-E2E-QFAE-13/checks/rehearse.py'
before='--before' in sys.argv
if before:sys.argv.remove('--before')
stage=old.read_text()
exec(compile(stage[:stage.index('reviews=wire')],str(old),'exec'))
run('derive',sys.executable,'-B',here/'boundary.py',ds,*([] if before else ['delivery']))
run('buildSource','javac','-proc:none',mb,'-d',up,ds/'BoundarySource.java')
run('publish','java','-Xmx340m','-XX:ActiveProcessorCount=2',mb,
    'com.marketdata.historical.qualified.BoundarySource',w/'mbdc',w/'packets',w/'seed.json')
run('buildDriver','javac','-proc:none',classpath,'-d',ds,ds/'BookDriver.java')
probe('wireResults','BookDriver',w/'received',jar,chain,w/'packets',w/'publish.log',pins[0])
if 'PYTHONPATH' in os.environ:env['PYTHONPATH']=os.environ['PYTHONPATH']
if before:
    run('check',sys.executable,'-B',here/'consumer.py',w/'received','before')
else:
    run('check',sys.executable,'-B',here/'metrics.py',w/'received')
    run('math',sys.executable,'-B',here/'differentials.py',w/'received')
