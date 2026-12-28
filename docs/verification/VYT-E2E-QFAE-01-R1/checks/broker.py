"""Fresh single-node Kafka process with an unclean broker exit after an independent read_committed receipt."""
import base64
import hashlib
import os
from pathlib import Path
import socket
import subprocess as sp
import sys
import time
import uuid

work=Path(sys.argv[1]).resolve()
cp=Path(sys.argv[2]).resolve(strict=True)
url=sys.argv[3]
assert __debug__ and not work.is_relative_to(Path.cwd())
work.mkdir()
def port():
    s=socket.socket()
    s.bind(('127.0.0.1',0))
    return s
with port() as a,port() as b:
    address='127.0.0.1:'+str(a.getsockname()[1])
    controller='127.0.0.1:'+str(b.getsockname()[1])
cfg=work/'broker.properties'
cfg.write_text(f"""process.roles=broker,controller
node.id=1
listeners=PLAINTEXT://{address},CONTROLLER://{controller}
advertised.listeners=PLAINTEXT://{address}
controller.quorum.voters=1@{controller}
controller.listener.names=CONTROLLER
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
inter.broker.listener.name=PLAINTEXT
log.dirs={(work/'data').as_posix()}
log.cleaner.enable=false
auto.create.topics.enable=false
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
""",encoding='utf8')
identity=base64.urlsafe_b64encode(uuid.uuid4().bytes).decode().rstrip('=')
schema='rst_'+uuid.uuid4().hex[:12]
args=work/'args'
args.write_text(cp.read_text().replace('-cp "', '-cp "'+work.as_posix()+os.pathsep))
sp.run(['javac','-proc:none','-encoding','UTF-8','@'+str(cp),'-d',work,
        Path(__file__).with_name("BrokerWitness.java")],check=True)
java=['java','-XX:ActiveProcessorCount=2','-Xmx360m','-Duser.timezone=UTC','@'+str(args)]
sp.run([*java,'kafka.tools.StorageTool','format','-t',identity,'-c',cfg],check=True,cwd=work)
proof=[work/'proof.json'] if sys.argv[4:]==['archive'] else []
for mode in ['start','restore']:
    with (work/(mode+'.log')).open('xb') as out:
        broker=sp.Popen([*java,'kafka.Kafka',cfg],stdout=out,stderr=sp.STDOUT,cwd=work)
        try:
            for _ in range(200):
                if broker.poll() is not None:
                    raise ValueError("Local broker exited")
                try:
                    with socket.create_connection(('127.0.0.1',int(address.split(':')[1])),timeout=.5):
                        break
                except OSError:
                    time.sleep(.2)
            else:
                raise TimeoutError("No listener")
            sp.run([*java,'com.qfae.ingestion.shadow.BrokerWitness',url,address,schema,mode,*proof],check=True,timeout=150)
            if mode=='start' and proof:
                proof.append(hashlib.sha256(proof[0].read_bytes()).hexdigest())
        finally:
            if broker.poll() is None:
                broker.kill()
            broker.wait(timeout=30)
