"""Read-only observer for the isolated MBDC gateway script. No MBDC source or artifact writes."""
import os
import subprocess
import sys
from pathlib import Path

root, day, bss, out = (Path(a).resolve() for a in sys.argv[1:])
if out.is_relative_to(root) or not (day/'BOOT-INF/classes').is_dir() or not bss.is_file():
    raise ValueError("Supply a separate rehearsal and new external scratch path")
out.mkdir(parents=True, exist_ok=False)
allow = ('USERPROFILE LOCALAPPDATA APPDATA PATH JAVA_HOME SYSTEMROOT SYSTEMDRIVE HOMEPATH HOMEDRIVE '
         'TEMP TMP USERNAME PROGRAMFILES NUMBER_OF_PROCESSORS OS PATHEXT WINDIR COMSPEC').split()
env = {k: v for k, v in os.environ.items() if k.upper() in allow}
arg = out/'args'
cp = (day/'args').read_text()
assert cp.startswith('-cp "' + day.as_posix() + os.pathsep)
arg.write_text(cp.replace('-cp "', '-cp "' + out.as_posix() + os.pathsep))
audit = root/'docs/verification/VYT-E2E-10A/rehearsal/Audit.java'
name = 'HybridGatewayTest.java'
test = (root/'src/test/java/com/marketdata'/name).read_text(encoding='utf8')
key = 'authority.current(1026,key)'
sites = ['suspended', 'secondary', 'heartbeat', 'reopening', 'recovered', 'mixed',
         'denied', 'denied', 'withdrawn', 'withdrawn']
assert test.count(key) == len(sites)
parts = test.split(key)
test = parts[0] + ''.join(f'observe("{label}",{key})' + rest for label, rest in zip(sites, parts[1:]))
start = 'JsonNode doc=authority.current(token,key);'
assert test.count(start) == 1
test = test.replace(start, start + '\n            if (token==1026) observe("initial",doc);')
start = 'var mixed=receipt.at("/decision/selection");'
assert test.count(start) == 1
test = test.replace(start, start + '\n        observe("prior",authority.replay(receipt.path("decisionId").asLong()));')
start = 'static ByteBuffer side('
assert test.count(start) == 1
test = test.replace(start, r'''
    private static synchronized JsonNode observe(String label,JsonNode response) {
        var when=Instant.now();
        try {
            java.nio.file.Files.writeString(java.nio.file.Path.of("transitions.tsv"),
                    label+"\t"+when+"\t"+response+"\n",java.nio.file.StandardOpenOption.CREATE,
                    java.nio.file.StandardOpenOption.APPEND);
        } catch (IOException e) { throw new UncheckedIOException(e); }
        return response;
    }
    ''' + start)
(out/name).write_text(test, encoding='utf8')
subprocess.run(['javac','-proc:none','-encoding','UTF-8','-d',out,'@'+str(arg),audit,out/name],
               cwd=out, env=env, check=True)
subprocess.run(['java','-Xmx900m','-Dapi.version=1.44','-Djava.net.preferIPv4Stack=true','-Duser.timezone=UTC',
                '-Disolated.test.infrastructure=true','-Dmbdc.recovery.kafka-test=true','-Dphase9.bss='+str(bss),
                '@'+str(arg),'Audit','com.marketdata.HybridGatewayTest'],cwd=out,env=env,check=True)
