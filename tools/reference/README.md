# ref.py: reference statistics

The script reads LogGrid CSV files and computes count, sum, min and max of the valid values, plus how many lines were rejected. It is slow and simple on purpose: its output is the ground truth that LogGrid and Flink results are checked against.

## Usage

Run from the repository root:

```bash
python tools/reference/ref.py data.csv         # one file
python tools/reference/ref.py data/            # all *.csv in a directory
```

A directory means all its `*.csv` files, sorted by name, without subdirectories. Requirements: Python 3.9+, no extra packages.

## Output

One JSON line:

```json
{"count": 8, "errors": 16, "sum_scaled": -1038565432109, "min_scaled": -9223372036854775807, "max_scaled": 9223372036854775807, "scale": 10000000000, "sum": -103.8565432109}
```

- `count`: lines with a valid value.
- `errors`: every other line, blank lines included. Same as `errors` in LogGrid.
- `sum_scaled`, `min_scaled`, `max_scaled`: exact sum, minimum and maximum of the valid values, multiplied by `scale` (10^10) and written as integers. They correspond to `sumScaled`, `minScaled` and `maxScale` in LogGrid's `stats`. `min_scaled` and `max_scaled` are `null` when `count` is 0.
- `scale`: 10^10, the same as `LogSystem::kValueScale`.
- `sum`: `sum_scaled / scale` as a float, for reading by eye only.

When comparing with LogGrid, `count`, `errors`, `sum_scaled`, `min_scaled` and `max_scaled` must be equal (`==`), with no tolerance. If `sum_scaled` is outside int64, LogGrid reports `"overflow": true` and leaves `sum` out instead.

## Line rules

These are the LogGrid parser's rules (`NetClient/src/processing/TelemetryParser.hpp`, `NetClient/src/processing/FileProcessor.hpp`). A change on either side must be made on both.

1. A line ends at `\n` or at the end of the file, so a last line without `\n` still counts.
2. One trailing `\r` is removed.
3. The line must have exactly 4 comma-separated fields: `id,timestamp,channel,value`. `id`, `timestamp` and `channel` are not checked.
4. `value` must be `-?digits[.digits]` with 1 to 10 digits after the dot, and `value × 10^10` must fit in int64 (absolute value at most 2^63 − 1).
5. A line that passes all of the above is ok; any other line is an error.

So all of these are errors: a blank line, an empty value, `nan`, `inf`, `-1.5e2`, `+1.0`, `.5`, `5.`, ` 1.0`, `1_000`, 11 or more fraction digits, and `922337203.6854775808`.

## Test data

`make_test.py` writes `test.csv`, a small file with one line for every rule above. Each line in the script has a comment saying whether it is ok or an error.

```bash
cd tools/reference
python make_test.py              # writes test.csv
python ref.py test.csv
```

Expected output is the JSON shown in [Output](#output).

## Why it is written this way

- **Binary mode**: files are opened with `"rb"`, so `\r` and non-ASCII bytes reach the rules exactly as LogGrid sees them. Text mode would treat a lone `\r` as a line end, which LogGrid does not.
- **Integers, not float**: the value is split into digits and scaled with integer arithmetic, so nothing is rounded and `sum_scaled` is exact regardless of order.
- **`set_int_max_str_digits(0)`**: Python 3.11+ refuses `int()` on strings longer than 4300 digits. Without this, a very long value would crash the script instead of being counted as an error.
