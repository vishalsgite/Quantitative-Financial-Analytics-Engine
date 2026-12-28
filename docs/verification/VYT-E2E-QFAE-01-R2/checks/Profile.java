import jdk.jfr.consumer.*;
import java.util.*;
import java.nio.file.Path;
public class Profile {
 public static void main(String[] args)throws Exception{
    Map<String,Map<String,Long>> metrics=new TreeMap<>();
    try(var file=new RecordingFile(Path.of(args[0]))){
     while(file.hasMoreEvents()){
        var e=file.readEvent();
        String type=e.getEventType().getName();
        if(!Set.of("jdk.NativeMethodSample","jdk.ExecutionSample","jdk.ObjectAllocationSample",
            "jdk.JavaMonitorEnter","jdk.SocketRead","jdk.SocketWrite","jdk.FileRead","jdk.FileWrite","jdk.ThreadPark").contains(type))continue;
        var trace=e.getStackTrace();
        if(trace==null)continue;
        var kind=type.substring(4);
        long n=kind.equals("ObjectAllocationSample")?e.getLong("weight"):kind.endsWith("Sample")?1:e.getDuration().toNanos()/1000000;
        String owner="",leaf="",pkg="";
        var seen=new HashSet<String>();
        for(var frame:trace.getFrames()){
            String c=frame.getMethod().getType().getName();
            String key=c+"."+frame.getMethod().getName();
            if(leaf.isEmpty()) leaf=key;
            if(pkg.isEmpty() && c.contains(".") && !c.startsWith("java.") && !c.startsWith("jdk.") && !c.startsWith("sun."))pkg=c.split("[.$/]")[0]+"."+c.split("[.$/]")[1];
            if(c.startsWith("com.qfae.") && !c.contains("$$")) {
                if(owner.isEmpty())owner=key;
                if(seen.add(key))add(metrics,kind+".ourStack",key,n);
            }
        }
        add(metrics,kind+".leaf",leaf,n);
        add(metrics,kind+".package",pkg,n);
        add(metrics,kind+".owner",owner,n);
     }
    }
    metrics.forEach((k,v)->{
        System.out.println(k+" "+v.values().stream().mapToLong(x->x).sum());
        v.entrySet().stream().sorted(Map.Entry.<String,Long>comparingByValue().reversed()).limit(40)
            .forEach(x->System.out.println("  "+x.getValue()+" "+x.getKey()));
    });
 }
 static void add(Map<String,Map<String,Long>> metrics,String group,String label,long n) {
    metrics.computeIfAbsent(group,x->new HashMap<>()).merge(label,n,Long::sum);
 }
}
