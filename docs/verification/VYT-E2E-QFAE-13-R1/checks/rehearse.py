"""Disposable V13 fixture bootstrap and packaged publisher, history and reader checks.
Run from QFAE with the sibling MBDC packages installed. Local Kafka only.
"""
from pathlib import Path
import sys
assert __debug__
here=Path(__file__).resolve().parent
old=here.parents[1]/'VYT-E2E-QFAE-13/checks'
reader=here.parents[1]/'VYT-E2E-QFAE-14/checks'
baseline='--before' in sys.argv
if baseline:sys.argv.remove('--before')
# Reuse classpath discovery, the seed, MBDC SQL producer and disposable endpoint guard.
stage=(old/'rehearse.py').read_text()
exec(compile(stage[:stage.index('reviews=wire')],str(old/'rehearse.py'),'exec'))
run('makeRecovery',sys.executable,'-B',here/'recovery.py',ds,*([] if baseline else ['audit']))
run('compileRecovery','javac','-proc:none',classpath,'-d',ds,ds/'NoRetry.java')
producer=(reader/'NativeBook.java').read_text()
book=(reader/'BookDriver.java').read_text()
if baseline:
    # Keep the old expiry for the quarantine reproducer. The new positive
    # control also needs time remaining and the exact matching future.
    for a,b in [('1,9,12','1,2,5'),('token==9','token==2'),('token==12','token==5'),
                ('token!=12','token!=5'),('id(11)','id(4)'),('other.scope(),13','other.scope(),6'),
                ('event(book,12','event(book,5'),('event(book,13','event(book,6'),('event(book,14','event(book,7')]:
        producer=producer.replace(a,b)
    book=book[:book.index('            var settings=parse(')]+book[book.index('            sql.execute("drop schema'):]
    book=book.replace('0,8,11','0,1,4').replace('n!=11','n!=4').replace('n==8?','n==1?')
    book='\n'.join(x for x in book.splitlines() if 'if(label.equals("L20"))' not in x)
(up/'NativeBook.java').write_text(producer)
(ds/'BookDriver.java').write_text(book)
run('compileBooks','javac','-proc:none',mb,'-d',up,up/'NativeBook.java')
run('native','java',mb,'com.marketdata.historical.qualified.NativeBook',w/'mbdc',w/'packets',w/'seed.json')
run('compileImport','javac','-proc:none',classpath,'-d',ds,ds/'BookDriver.java')
def challenge(tag,cls,expect,*args):
    try:probe(tag,cls,*args)
    except sp.CalledProcessError:
        assert baseline and expect in (w/(tag+'.log')).read_text(errors='replace')
        print('observed',expect)
    else:assert not baseline, 'inspect positive timing control before retrying the bounded failure witness'
challenge('wireFinal','BookDriver','QUARANTINE_BOOK_DEPTH',w/'wireFinal',jar,chain,w/'packets',w/'native.log',pins[0])
challenge('short','NoRetry','EXIT_ZERO_WITH_UNPROJECTED_RESULT',w/'short',jar,chain,'expiry',6000)
if not baseline:
    probe('coldFinal','NoRetry',w/'coldFinal',jar,chain,'expiry',30000)
    if 'PYTHONPATH' in os.environ:env['PYTHONPATH']=os.environ['PYTHONPATH']
    run('schema',sys.executable,'-B',reader/'consumer.py',w/'wireFinal',w/'coldFinal')
    run('price',sys.executable,'-B',reader/'marks.py',w/'wireFinal')
