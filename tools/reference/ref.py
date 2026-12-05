"""LogGrid reference program: count, sum, min, max and the error counter.

Its output is the ground truth for LogGrid and Flink.
Usage: python ref.py <file.csv | directory>
A directory means all its *.csv files, sorted by name, without subdirectories.
Output: one JSON line. min_scaled and max_scaled are null when no line is ok.

The line rules are the LogGrid parser's (NetClient/src/processing/TelemetryParser.hpp and
FileProcessor.hpp), so that every field can be compared with ==.
"""

import json, sys, re
from pathlib import Path

#line format: id,timestamp,channel,value
#only the field count and the value are checked
FIELD_COUNT = 4
SCALE_DIGITS = 10
SCALE = 10**SCALE_DIGITS
INT64_MAX = 2**63 - 1

VALUE = re.compile(rb"(-?)([0-9]+)(?:\.([0-9]{1,%d}))?" % SCALE_DIGITS)

def parse_line(line):
    """Return the value of one line as an exact integer value * 10^10, or None for an error.
    line is one line without its trailing \\n.
    """
    if line.endswith(b"\r"):
        line = line[:-1]
    fields = line.split(b",")
    if len(fields) != FIELD_COUNT:
        return None
    match = VALUE.fullmatch(fields[3])
    if not match:
        return None
    sign, integer, fraction = match.groups()
    fraction = fraction or b""
    scaled = int(integer) * SCALE + int(fraction.ljust(SCALE_DIGITS, b"0"))
    if scaled > INT64_MAX:
        return None
    return -scaled if sign else scaled

def valid_values(paths, stats):
    """Yield every ok value (scaled) and update stats in place.
    stats is complete only after the generator is exhausted.
    """
    for path in paths:
        with open(path, "rb") as f:
            for raw in f:
                value = parse_line(raw.removesuffix(b"\n"))
                if value is None:
                    stats["errors"] += 1
                    continue
                stats["count"] += 1
                stats["min_scaled"] = value if stats["min_scaled"] is None else min(stats["min_scaled"], value)
                stats["max_scaled"] = value if stats["max_scaled"] is None else max(stats["max_scaled"], value)
                yield value

def input_files(arg):
    path = Path(arg)
    if not path.is_dir():
        return [path]
    files = sorted(path.glob("*.csv"))
    if not files:
        sys.exit(f"error: no *.csv files in {path}")
    return files

def main():
    if len(sys.argv) != 2:
        sys.exit("usage: python ref.py <file.csv | directory>")
    if hasattr(sys, "set_int_max_str_digits"):
        sys.set_int_max_str_digits(0)
    stats = {"count": 0, "errors": 0, "sum_scaled": 0, "min_scaled": None, "max_scaled": None,
             "scale": SCALE, "sum": 0.0}
    stats["sum_scaled"] = sum(valid_values(input_files(sys.argv[1]), stats))
    stats["sum"] = stats["sum_scaled"] / SCALE
    print(json.dumps(stats))

if __name__ == "__main__":
    main()
