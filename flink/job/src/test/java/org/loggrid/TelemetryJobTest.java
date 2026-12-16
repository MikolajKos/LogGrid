package org.loggrid;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.fs.Path;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.io.RandomAccessFile;
import java.nio.file.Files;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TelemetryJobTest {
    @Rule
    public TemporaryFolder temp = new TemporaryFolder();

    @Test
    public void parsesFixedPointValuesExactly() {
        assertThat(TelemetryJob.parseLine("a,b,c,12")).isEqualTo(120_000_000_000L);
        assertThat(TelemetryJob.parseLine("a,b,c,-1.23")).isEqualTo(-12_300_000_000L);
        assertThat(TelemetryJob.parseLine("a,b,c,0.0000000001")).isEqualTo(1);
        assertThat(TelemetryJob.parseLine("a,b,c,922337203.6854775807")).isEqualTo(Long.MAX_VALUE);
    }

    @Test
    public void rejectsMalformedRowsAndOverflow() {
        for (String line : new String[]{"a,b,1", "a,b,c,", "a,b,c,.5", "a,b,c,1.", "a,b,c,+1",
                "a,b,c,1,2", "a,b,c,0.12345678901", "a,b,c,-922337203.6854775808", "a,b,c,922337204"}) {
            assertThat(TelemetryJob.parseLine(line)).as(line).isEqualTo(Long.MIN_VALUE);
        }
    }

    @Test
    public void requiresInputPath() {
        assertThatThrownBy(() -> TelemetryJob.main(new String[0]))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Usage");
    }

    @Test
    public void splitsOneFileAtFiveMiBIntervals() throws Exception {
        var file = temp.newFile();
        var path = new Path(file.toURI());
        var format = new TelemetryJob.ChunkInputFormat(path);
        long chunk = 5L * 1024 * 1024;
        try (var data = new RandomAccessFile(file, "rw")) {
            assertThat(format.createInputSplits(4)).hasSize(1);
            data.setLength(chunk);
            assertThat(format.createInputSplits(4)).hasSize(1);
            data.setLength(2 * chunk + 1);
            var splits = format.createInputSplits(4);
            assertThat(splits).hasSize(3);
            for (int i = 0; i < splits.length; i++) {
                assertThat(splits[i].getStart()).isEqualTo(i * chunk);
                assertThat(splits[i].getLength()).isEqualTo(i == 2 ? 1 : chunk);
            }
        }
    }

    @Test
    public void reportsOnlyExhaustedSplitsWhenEnabled() throws Exception {
        var file = temp.newFile();
        Files.writeString(file.toPath(), "a,b,c,1\na,b,c,2\n");
        var output = new ByteArrayOutputStream();
        var previous = System.out;
        try (var capture = new PrintStream(output)) {
            System.setOut(capture);
            for (boolean report : new boolean[]{false, true}) {
                var format = new TelemetryJob.ChunkInputFormat(new Path(file.toURI()), report);
                format.configure(new Configuration());
                var split = format.createInputSplits(1)[0];
                format.open(split);
                format.nextRecord("");
                format.close();
                assertThat(output.size()).isZero();

                format.open(split);
                while (!format.reachedEnd()) {
                    format.nextRecord("");
                }
                format.close();
                if (!report) {
                    assertThat(output.size()).isZero();
                }
            }
        } finally {
            System.setOut(previous);
        }
        assertThat(output.toString().trim()).isEqualTo("LOGGRID_SPLIT_DONE 0");
    }

    private TelemetryJob.Stats read(String text) throws Exception {
        var file = temp.newFile();
        Files.writeString(file.toPath(), text);
        var path = new Path(file.toURI());
        var format = new TelemetryJob.ChunkFormat(false);
        var stats = new TelemetryJob.Stats();
        for (var split : TelemetryJob.enumerateChunks(new Path[]{path}, 4)) {
            try (var reader = format.createReader(new Configuration(), split)) {
                for (var batch = reader.readBatch(); batch != null; batch = reader.readBatch()) {
                    for (var row = batch.next(); row != null; row = batch.next()) {
                        stats.add(TelemetryJob.parseLine(row.getRecord()));
                    }
                    batch.releaseBatch();
                }
            }
        }
        return stats;
    }

    @Test
    public void bulkReaderPreservesRowsAcrossBatchBoundaries() throws Exception {
        for (int rows : new int[]{0, 4095, 4096, 4097, 8192}) {
            var stats = read(",,,1\n".repeat(rows));
            assertThat(stats.count).isEqualTo(rows);
            assertThat(stats.sum).isEqualTo(rows * 10_000_000_000L);
            assertThat(stats.errors).isZero();
        }
    }

    @Test
    public void enumeratedSplitsAreStableRegardlessOfParallelism() throws Exception {
        var file = temp.newFile();
        long chunk = 5L * 1024 * 1024;
        try (var data = new RandomAccessFile(file, "rw")) {
            data.setLength(chunk + 42);
        }
        for (int parallelism : new int[]{1, 4}) {
            var splits = TelemetryJob.enumerateChunks(new Path[]{new Path(file.toURI())}, parallelism);
            assertThat(splits).extracting(s -> s.splitId()).containsExactly("0", "1");
            assertThat(splits).extracting(s -> s.offset()).containsExactly(0L, chunk);
            assertThat(splits).extracting(s -> s.length()).containsExactly(chunk, 42L);
        }
    }

    @Test
    public void removesExactlyOneCarriageReturn() throws Exception {
        var stats = read("a,b,c,1\r\n,,,2\r\r\n,,,3\n");
        assertThat(stats.count).isEqualTo(2);
        assertThat(stats.errors).isOne();
        assertThat(stats.sum).isEqualTo(40_000_000_000L);
    }

    @Test
    public void readsBoundaryRowsOnceWithOrWithoutFinalNewline() throws Exception {
        for (int offset : new int[]{-1, 0, 1}) {
            String prefix = "x".repeat(5 * 1024 * 1024 - 5 + offset) + ",,,1\n";
            var stats = read(prefix + ",,,2\n,,,3");
            assertThat(stats.count).isEqualTo(3);
            assertThat(stats.errors).isZero();
            assertThat(stats.sum).isEqualTo(60_000_000_000L);
        }
    }

    @Test
    public void preservesOverflowAcrossRowsAndPartitions() {
        var left = new TelemetryJob.Stats();
        left.add(Long.MAX_VALUE);
        var right = new TelemetryJob.Stats();
        right.add(1);
        left.merge(right);
        assertThat(left.overflow).isTrue();
        right.add(Long.MAX_VALUE);
        right.add(-1);
        var total = new TelemetryJob.Stats();
        total.merge(right);
        assertThat(total.count).isEqualTo(3);
        assertThat(total.toJson()).contains("\"overflow\":true", "\"sum_scaled\":null", "\"sum\":null");
    }
}
