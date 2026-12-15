package org.loggrid;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class TelemetryJob {
    private static final long SCALE = 10_000_000_000L;
    //The parser limits the magnitude to Long.MAX_VALUE, so Long.MIN_VALUE always signals an error.
    private static final long INVALID = Long.MIN_VALUE;

    public static void main(String[] args) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRuntimeMode(RuntimeExecutionMode.BATCH);

        String input = args.length == 0 ? "/data/logs/ch60x8.csv" : args[0];
        if (args.length == 0 && !java.nio.file.Files.exists(java.nio.file.Path.of(input))
                && java.nio.file.Files.isRegularFile(java.nio.file.Path.of("/data/ch60x8.csv"))) {
            input = "/data/ch60x8.csv";
        }
        var source = FileSource.forRecordStreamFormat(new TextLineInputFormat(), new Path(input)).build();
        var lines = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Telemetry CSV");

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

        int end = line.endsWith("\r") ? line.length() - 1 : line.length();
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
        public long min = Long.MAX_VALUE;
        public long max = Long.MIN_VALUE;

        void add(long value) {
            if (value == INVALID) {
                errors++;
                return;
            }
            count++;
            sum = Math.addExact(sum, value);
            min = Math.min(min, value);
            max = Math.max(max, value);
        }

        void merge(Stats other) {
            count += other.count;
            errors += other.errors;
            sum = Math.addExact(sum, other.sum);
            min = Math.min(min, other.min);
            max = Math.max(max, other.max);
        }

        String toJson() {
            return """
                    {"count":%d,"errors":%d,"sum_scaled":%d,"min_scaled":%s,"max_scaled":%s,"scale":%d,"sum":%s}"""
                    .formatted(count, errors, sum, count == 0 ? null : min,
                            count == 0 ? null : max, SCALE, java.math.BigDecimal.valueOf(sum, 10));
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
