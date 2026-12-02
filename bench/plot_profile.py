"""Groups a perf profile of profile_chunk into components and draws a bar chart (SVG).

Reads every sample of a perf.data file with `perf script` and adds its period
(self time) to one of the groups below, matched by the sampled symbol. Kernel
samples are split by the system call they belong to, named by the libc wrapper
in the stack: lseek belongs to seeking (tellg() or seekg()), read to reading the file. User-space stacks
may be cut short without frame pointers, so they are used only to tell whether
istream::sentry was called from tellg() or from getline().

Usage (from the repository root):
    python3 bench/plot_profile.py <perf.data> <out.svg> "<title>"
"""

import argparse
import glob
import os
import re
import shutil
import subprocess
import sys
from html import escape

# lseek comes from tellg() per line in the old FileProcessor and from seekg() per block
# in BufferedChunkProcessor, so the label names both
TELLG = "Seeking (tellg, seekg) with lseek"
GETLINE = "std::getline and copying into std::string"
KERNEL_READ = "Kernel: reading the file (read)"
OTHER = "other"

# (label, pattern on "dso symbol") for user-space samples, checked in order; first match wins
GROUPS = [
    (TELLG, r"istream::tellg|filebuf.*seekoff|lseek"),
    ("Value parser (ParseScaledValue, ParseDigits)", r"TelemetryParser::"),
    # FileProcessor or BufferedChunkProcessor, with the helpers the compiler did not inline
    ("ProcessChunk (inlined ParseLine, GetField)",
     r"(FileProcessor|BufferedChunkProcessor)::(ProcessChunk|ProcessLine|FindFirstLineStart)"),
    (GETLINE, r"std::getline|basic_string.*_M_append|istream::sentry"),
    ("libc (memchr, memory copies)", r"libc\.so|memchr"),
]


def perf_binary():
    """perf for the running kernel, else perf on PATH, else the newest linux-tools version."""
    kernel = f"/usr/lib/linux-tools/{os.uname().release}/perf"
    if os.path.exists(kernel):
        return kernel
    on_path = shutil.which("perf")
    if on_path:
        return on_path
    found = glob.glob("/usr/lib/linux-tools/*/perf")
    if not found:
        sys.exit("perf not found (sudo apt install linux-tools-generic)")
    # Numeric order, so 6.8.0-100 comes after 6.8.0-99
    return max(found, key=lambda p: [int(n) for n in re.findall(r"\d+", p)])


def samples(data_path):
    """Yields (period, frames) per sample; frames are (symbol, dso), innermost first."""
    out = subprocess.run([perf_binary(), "script", "-i", data_path, "-F", "period,ip,sym,dso"],
                         capture_output=True, text=True, check=True).stdout
    period, frames = None, []
    for line in out.splitlines() + [""]:
        if not line.strip():
            if period is not None and frames:
                yield period, frames
            period, frames = None, []
        elif period is None:
            period = int(line.split()[0])
        else:
            m = re.match(r"\s*[0-9a-f]+\s+(.*)\s+\((.*)\)$", line)
            if m:
                frames.append((m.group(1), m.group(2)))


def classify(frames):
    symbol, dso = frames[0]
    if dso == "[kernel.kallsyms]":
        # Most kernel time is the system call entry and exit itself, so the
        # call is named by the libc wrapper above it in the stack (llseek, read)
        names = [sym for sym, _ in frames]
        if any("lseek" in n or "tellg" in n for n in names):
            return TELLG
        if any(n.startswith("read@") or n in ("read", "__libc_read") or "sys_read" in n
               or "underflow" in n for n in names):
            return KERNEL_READ
        return OTHER                # page faults, program start and exit
    if "istream::sentry" in symbol:
        return TELLG if any("tellg" in sym for sym, _ in frames[1:]) else GETLINE
    for label, pattern in GROUPS:
        if re.search(pattern, f"{dso} {symbol}"):
            return label
    return OTHER


def recorded_input(data_path):
    """File name passed to profile_chunk, read from the command line stored in perf.data."""
    out = subprocess.run([perf_binary(), "report", "-i", data_path, "--header-only"],
                         capture_output=True, text=True).stdout
    for line in out.splitlines():
        if line.startswith("# cmdline :"):
            # The data file is the first argument after profile_chunk; perf's own
            # arguments before it (such as -o out.data) are not the input
            args = line.split()[3:]
            for i, arg in enumerate(args[:-1]):
                if arg.endswith("profile_chunk"):
                    return args[i + 1].rsplit("/", 1)[-1]
    return "?"


def load_groups(data_path):
    """Percent of the total sampled period per group."""
    totals = {label: 0.0 for label, _ in GROUPS}
    totals[KERNEL_READ] = 0.0
    totals[OTHER] = 0.0
    for period, frames in samples(data_path):
        totals[classify(frames)] += period
    total = sum(totals.values())
    if total == 0:
        sys.exit(f"no samples with call chains in {data_path}; record with perf record -g")
    return {label: 100 * value / total for label, value in totals.items()}


def render(totals, title, input_name):
    rows = sorted(((l, v) for l, v in totals.items() if l != OTHER), key=lambda r: -r[1])
    rows.append((OTHER, totals[OTHER]))
    width, row_h, top, left = 820, 46, 92, 380
    height = top + row_h * len(rows) + 40
    plot_w = width - left - 90
    scale = plot_w / max(v for _, v in rows)

    out = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" width="{width}" '
           f'height="{height}" role="img" aria-label="{escape(title)}">',
           """<style>
      :root { --surface: #ffffff; --text: #191919; --muted: #666666; --hi: #257de0; --lo: #b3b3b3; }
      @media (prefers-color-scheme: dark) {
        :root { --surface: #191919; --text: #efefef; --muted: #9c9c9c; --hi: #338ced; --lo: #5c5c5c; } }
      text { font-family: system-ui, -apple-system, 'Segoe UI', sans-serif; fill: var(--text); }
      .muted { fill: var(--muted); }
    </style>""",
           f'<rect width="{width}" height="{height}" fill="var(--surface)"/>',
           f'<text x="24" y="34" font-size="18" font-weight="600">{escape(title)}</text>',
           '<text x="24" y="58" font-size="13" class="muted">Share of perf samples (self time), '
           f'RelWithDebInfo build, {escape(input_name)} in one thread</text>']
    for i, (label, value) in enumerate(rows):
        y = top + i * row_h
        cls = "--hi" if label == TELLG else "--lo"
        w = max(value * scale, 1)
        out.append(f'<text x="{left - 12}" y="{y + 21}" font-size="13" text-anchor="end">{escape(label)}</text>')
        out.append(f'<rect x="{left}" y="{y + 6}" width="{w:.1f}" height="22" rx="4" fill="var({cls})">'
                   f'<title>{escape(label)}: {value:.1f}%</title></rect>')
        out.append(f'<text x="{left + w + 8:.1f}" y="{y + 22}" font-size="13" font-weight="600">{value:.1f}%</text>')
    out.append("</svg>")
    return "\n".join(out)


def main():
    parser = argparse.ArgumentParser(description="Bar chart of a profile_chunk perf profile")
    parser.add_argument("data", help="perf.data file recorded with perf record -g")
    parser.add_argument("out", help="output SVG file")
    parser.add_argument("title")
    args = parser.parse_args()
    input_name = recorded_input(args.data)
    totals = load_groups(args.data)
    with open(args.out, "w") as f:
        f.write(render(totals, args.title, input_name))
    for label, value in sorted(totals.items(), key=lambda r: -r[1]):
        print(f"{value:5.1f}%  {label}")


if __name__ == "__main__":
    main()
