package com.qfae.ingestion.shadow;

import java.io.BufferedReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;

public final class TailWitness {
    public static void main(String[] args) throws Exception {
        try (BufferedReader rows = Files.newBufferedReader(Path.of(args[0]))) {
            for (var line=rows.readLine(); line!=null; line=rows.readLine()) {
                String[] fields=line.split("\t");
                var values=Arrays.stream(fields[6].split(",")).mapToDouble(Double::parseDouble).toArray();
                var p=new Extremes.Policy(values.length,16,5,values.length,.05,Double.parseDouble(fields[1]),
                        Double.parseDouble(fields[2]),Integer.parseInt(fields[3]),Integer.parseInt(fields[4]),
                        500,22,Double.parseDouble(fields[5]),.5);
                var original=Extremes.tail(values,1,p);
                var mirrored=Extremes.tail(Arrays.stream(values).map(x->-x).toArray(),-1,p);
                if(!original.equals(mirrored)) throw new AssertionError("signed mismatch "+fields[0]);
                System.out.println(fields[0]+"\t"+HistoryWorker.JSON.writeValueAsString(original));
            }
        }
    }
}
