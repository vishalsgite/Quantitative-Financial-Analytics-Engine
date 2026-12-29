package com.qfae.ingestion.shadow;

import java.io.File;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import static com.qfae.ingestion.shadow.QuotedChainTest.*;

/** Alternate both extracted application classpaths under a common process and GC budget. */
public final class Matched {
    public static Runnable step(String phase) throws Exception {
        var grid=fixture(grids().get(1).split(","),Case.TICK_SPREAD,true);
        return () -> ClockCost.worker(phase,grid);
    }

    static URLClassLoader loader(String file) throws Exception {
        var command = Files.readString(Path.of(file)).strip();
        if (!command.startsWith("-cp \"") || !command.endsWith("\"")) throw new AssertionError();
        var urls=new ArrayList<URL>();
        for(String path:command.substring(5,command.length()-1).split(File.pathSeparator))
            urls.add(Path.of(path).toUri().toURL());
        return new URLClassLoader(urls.toArray(URL[]::new),ClassLoader.getPlatformClassLoader());
    }
    static Runnable job(URLClassLoader loader, String phase) throws Exception {
        Thread.currentThread().setContextClassLoader(loader);
        var own = Class.forName(Matched.class.getName(),true,loader);
        var worker=Class.forName("com.qfae.ingestion.shadow.ChainCutAnalytics",false,loader);
        System.out.println("WORKER "+phase+" "+worker.getProtectionDomain().getCodeSource().getLocation());
        if (worker.getClassLoader()!=loader) throw new AssertionError();
        return (Runnable)own.getMethod("step",String.class).invoke(null,phase);
    }

    public static void main(String[] args) throws Exception {
        try (var left=loader(args[0]); var right=loader(args[1])) {
            Runnable a=job(left,"before"), b=job(right,"after");
            for(int i=0;i<24;i++) {
                System.out.println("ROUND "+(i+1));
                for(int j=0;j<2;j++) {
                    boolean first=(i+j)%2==0;
                    Thread.currentThread().setContextClassLoader(first?left:right);
                    (first?a:b).run();
                }
            }
        }
    }
}
