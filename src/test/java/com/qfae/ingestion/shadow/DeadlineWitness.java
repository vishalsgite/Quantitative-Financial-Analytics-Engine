package com.qfae.ingestion.shadow;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;

/** Elapsed nanoseconds from the planned offer start. Arrival means the poll returned.
 * Completion requires validation in the independent read_committed observer. */
final class DeadlineWitness {
    enum Step { SUBMIT, JOURNAL, FIRST_ROUTE, SECOND_ROUTE }
    record Snapshot(int submitted, int journals, int routes, int pairs, int complete, int visible) {}

    private final long[][] done;
    private final long[][] arrived;
    private final long deadline;

    DeadlineWitness(int count, long deadline) {
        this.deadline = deadline;
        done = new long[Step.values().length][count];
        arrived = new long[done.length][count];
        for (long[] row : done) Arrays.fill(row, -1);
    }

    void record(int id, Step step, long poll, long checked) {
        int index = step.ordinal();
        if (poll < 0 || checked < poll || done[index][id] != -1) throw new AssertionError("Invalid observation");
        done[index][id] = checked;
        arrived[index][id] = poll;
    }

    private boolean present(long time) { return time >= 0 && time <= deadline; }

    long completion(int id) {
        long last = 0;
        for (long[] row : done) {
            if (row[id] < 0) return Long.MAX_VALUE;
            last = Math.max(last, row[id]);
        }
        return last;
    }

    Snapshot snapshot() {
        int submitted = 0, journals = 0, routes = 0, pairs = 0, complete = 0, visible = 0;
        for (int i = 0; i < done[0].length; i++) {
            if (present(done[0][i])) submitted++;
            if (present(done[1][i])) journals++;
            boolean first = present(done[2][i]), second = present(done[3][i]);
            if (first) routes++;
            if (second) routes++;
            if (first && second) pairs++;
            if (present(completion(i))) complete++;
            boolean polled = true;
            for (int j = 0; j < arrived.length; j++) polled &= done[j][i] >= 0 && present(arrived[j][i]);
            if (polled) visible++;
        }
        return new Snapshot(submitted, journals, routes, pairs, complete, visible);
    }

    void audit(String path, long[] scheduled, long[] started, long[] economicMillis,
               java.util.BitSet outside, String[] firstRoute) throws IOException {
        if (path == null) return;
        try (var out = Files.newBufferedWriter(Path.of(path), java.nio.file.StandardOpenOption.CREATE_NEW)) {
            out.write("source_offset\tmarket_ms\tscheduled_ns\tstart_send_ns\tsent_ns\tjournal_poll_ns\tjournal_ns"
                    + "\tfirst_route\tfirst_poll_ns\tfirst_ns\tsecond_poll_ns\tsecond_ns\toutside\n");
            for (int i = 0; i < started.length; i++) {
                out.write(i + "\t" + economicMillis[i] + "\t" + scheduled[i] + "\t" + started[i] + "\t" + done[0][i] +
                        "\t" + arrived[1][i] + "\t" + done[1][i] + "\t" + firstRoute[i] + "\t" + arrived[2][i] +
                        "\t" + done[2][i] + "\t" + arrived[3][i] + "\t" + done[3][i] + "\t" + outside.get(i) + "\n");
            }
        }
    }
}
