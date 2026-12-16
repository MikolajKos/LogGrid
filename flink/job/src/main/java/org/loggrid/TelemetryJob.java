package org.loggrid;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.core.fs.FileInputSplit;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.legacy.io.TextInputFormat;

import java.io.IOException;

public class TelemetryJob {
    private static final long SPLIT_BYTES = 5L * 1024 * 1024;
    private static final long SCALE = 10_000_000_000L;
    //The parser limits the magnitude to Long.MAX_VALUE, so Long.MIN_VALUE always signals an error.
    private static final long INVALID = Long.MIN_VALUE;

    public static void main(String[] args) throws Exception {
        boolean control = args.length == 2 && args[1].equals("--file-source");
        boolean reportSplits = args.length == 2 && args[1].equals("--report-splits");
        if ((args.length != 1 && !control && !reportSplits) || args[0].isBlank() || args[0].startsWith("--")) {
            throw new IllegalArgumentException("Usage: TelemetryJob <input> [--file-source | --report-splits]");
        }
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRuntimeMode(RuntimeExecutionMode.BATCH);
        var input = new Path(args[0]);
        var lines = control
                ? env.fromSource(FileSource.forRecordStreamFormat(new TextLineInputFormat(), input).build(),
                        WatermarkStrategy.noWatermarks(), "Telemetry CSV")
                : env.createInput(new ChunkInputFormat(input, reportSplits), Types.STRING);

        //Aggregate locally so the client receives one summary per partition instead of every row.
        var partials = lines.fullWindowPartition().aggregate(new TelemetryAggregate());
        var total = new Stats();
        try (var results = partials.executeAndCollect("LogGrid telemetry statistics")) {
            while (results.hasNext()) {
                total.merge(results.next());
            }
        }
        System.out.println(total.toJson());
    }

    // setNumSplits redistributes bytes evenly. LogGrid fixes every start offset at i * 5 MiB.
    static final class ChunkInputFormat extends TextInputFormat {
        private final boolean reportSplits;

        ChunkInputFormat(Path input) {
            this(input, false);
        }

        ChunkInputFormat(Path input, boolean reportSplits) {
            super(input);
            this.reportSplits = reportSplits;
        }

        /** Report only exhausted splits. Cancellation can also close a partially read split. */
        @Override
        public void close() throws IOException {
            var split = currentSplit;
            boolean completed = reportSplits && split != null && reachedEnd();
            super.close();
            if (completed) {
                System.out.println("LOGGRID_SPLIT_DONE " + split.getSplitNumber());
            }
        }

        @Override
        public FileInputSplit[] createInputSplits(int minNumSplits) throws IOException {
            var input = getFilePaths()[0];
            var file = input.getFileSystem().getFileStatus(input);
            if (file.isDir()) {
                throw new IOException("Expected a single CSV file. Use --file-source for a directory.");
            }
            long size = file.getLen();
            int count = Math.toIntExact(1 + (size - 1) / SPLIT_BYTES);
            var splits = new FileInputSplit[count];
            for (int i = 0; i < count; i++) {
                long start = i * SPLIT_BYTES;
                splits[i] = new FileInputSplit(i, file.getPath(), start,
                        Math.min(SPLIT_BYTES, size - start), new String[0]);
            }
            return splits;
        }
    }

    /**
     * Parses the fourth CSV field as an integer scaled by 10^10.
     * Returns {@code INVALID} for malformed rows, more than ten fractional digits or overflow.
     */
    static long parseLine(String line) {
        int start = 0;
        for (int field = 0; field < 3; field++) {
            int comma = line.indexOf(',', start);
            if (comma < 0) return INVALID;
            start = comma + 1;
        }

        // The input format already removes the CR in CRLF. A second CR is invalid.
        int end = line.length();
        boolean negative = start < end && line.charAt(start) == '-';
        if (negative) start++;
        if (start >= end || line.charAt(start) == '.') return INVALID;

        long value = 0;
        int decimals = 0;
        boolean afterDot = false;
        for (int i = start; i < end; i++) {
            char c = line.charAt(i);
            if (c == '.' && !afterDot) {
                afterDot = true;
                continue;
            }
            if (c < '0' || c > '9') return INVALID;
            if (afterDot && ++decimals > 10) return INVALID;
            int digit = c - '0';
            if (value > (Long.MAX_VALUE - digit) / 10) return INVALID;
            value = value * 10 + digit;
        }
        if (afterDot && decimals == 0) return INVALID;
        for (int i = decimals; i < 10; i++) {
            if (value > Long.MAX_VALUE / 10) return INVALID;
            value *= 10;
        }
        return negative ? -value : value;
    }

    /**
     * Tracks the count, sum and extrema of valid values and counts rejected rows.
     * Merging partial results combines these statistics across partitions.
     */
    public static class Stats {
        public long count;
        public long errors;
        public long sum;
        public boolean overflow;
        public long min = Long.MAX_VALUE;
        public long max = Long.MIN_VALUE;

        void add(long value) {
            if (value == INVALID) {
                errors++;
                return;
            }
            count++;
            addToSum(value);
            min = Math.min(min, value);
            max = Math.max(max, value);
        }

        private void addToSum(long value) {
            // Like LogGrid, keep counting after overflow and never publish a wrapped sum.
            try {
                sum = Math.addExact(sum, value);
            } catch (ArithmeticException e) {
                overflow = true;
            }
        }

        void merge(Stats other) {
            count += other.count;
            errors += other.errors;
            overflow |= other.overflow;
            addToSum(other.sum);
            min = Math.min(min, other.min);
            max = Math.max(max, other.max);
        }

        String toJson() {
            return """
                    {"count":%d,"errors":%d,"sum_scaled":%s,"min_scaled":%s,"max_scaled":%s,"scale":%d,"sum":%s%s}"""
                    .formatted(count, errors, overflow ? null : sum, count == 0 ? null : min,
                            count == 0 ? null : max, SCALE, overflow ? null : java.math.BigDecimal.valueOf(sum, 10),
                            overflow ? ",\"overflow\":true" : "");
        }
    }

    /**
     * Flink calls {@code add} for each CSV row to update the partition's accumulator.
     * Each partition returns a single {@link Stats} object.
     */
    public static class TelemetryAggregate implements AggregateFunction<String, Stats, Stats> {
        @Override
        public Stats createAccumulator() { return new Stats(); }

        @Override
        public Stats add(String line, Stats stats) {
            stats.add(parseLine(line));
            return stats;
        }

        @Override
        public Stats getResult(Stats stats) { return stats; }

        @Override
        public Stats merge(Stats left, Stats right) {
            left.merge(right);
            return left;
        }
    }
}
