package com.qfae;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class QfaeApplication {

	public static void main(String[] args) throws Exception {
        if (args.length == 1 && args[0].startsWith("--private-analytical-read=")) {
            com.qfae.ingestion.shadow.AnalyticalRead.run(args[0].substring("--private-analytical-read=".length()));
            return;
        }
        if (args.length == 1 && args[0].startsWith("--private-history=")) {
            com.qfae.ingestion.shadow.HistoryApplication.run(args[0].substring("--private-history=".length()));
            return;
        }
		SpringApplication.run(QfaeApplication.class, args);
	}

}
