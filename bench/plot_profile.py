"""Groups a perf profile of profile_chunk into components and draws a bar chart (SVG).

Reads `perf report` output for a perf.data file and sums the self time of each
sample into one of the groups below, matched by symbol. Kernel samples go to the
tellg() group: in this loop the only system call per line is the lseek made by tellg().

Usage (from the repository root):
    python3 bench/plot_profile.py <perf.data> <out.svg> "<title>"
"""

import glob
import re
import subprocess
import sys
from html import escape

# (label, pattern on "dso symbol"), checked in order; the first match wins
GROUPS = [
    ("tellg() z wywołaniem systemowym lseek",
     r"istream::tellg|filebuf.*seekoff|llseek|istream::sentry|\[k\]"),
    ("Parser wartości (ParseScaledValue, ParseDigits)", r"TelemetryParser::"),
    ("FileProcessor::ProcessChunk (z wklejonymi ParseLine i GetField)", r"FileProcessor::ProcessChunk"),
    ("std::getline i kopiowanie do std::string", r"std::getline|basic_string.*_M_append"),
    ("libc bez symboli (memchr, kopiowanie pamięci)", r"libc\.so|memchr"),
]
OTHER = "pozostałe"


def load_groups(data_path):
    perf = sorted(glob.glob("/usr/lib/linux-tools/*/perf"))
    if not perf:
        sys.exit("perf not found in /usr/lib/linux-tools (sudo apt install linux-tools-generic)")
    out = subprocess.run([perf[-1], "report", "-i", data_path, "--stdio", "--no-children",
                          "-g", "none", "--sort", "dso,symbol"],
                         capture_output=True, text=True, check=True).stdout
    totals = {label: 0.0 for label, _ in GROUPS}
    totals[OTHER] = 0.0
    for line in out.splitlines():
        m = re.match(r"\s*([\d.]+)%\s+(.*)", line)
        if not m:
            continue
        share, rest = float(m.group(1)), m.group(2)
        for label, pattern in GROUPS:
            if re.search(pattern, rest):
                totals[label] += share
                break
        else:
            totals[OTHER] += share
    return totals


def render(totals, title):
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
           '<text x="24" y="58" font-size="13" class="muted">Udział próbek perf (czas własny funkcji), '
           'build RelWithDebInfo, ch60.csv w jednym wątku</text>']
    for i, (label, value) in enumerate(rows):
        y = top + i * row_h
        cls = "--hi" if label.startswith("tellg") else "--lo"
        w = max(value * scale, 1)
        out.append(f'<text x="{left - 12}" y="{y + 21}" font-size="13" text-anchor="end">{escape(label)}</text>')
        out.append(f'<rect x="{left}" y="{y + 6}" width="{w:.1f}" height="22" rx="4" fill="var({cls})">'
                   f'<title>{escape(label)}: {value:.1f}%</title></rect>')
        out.append(f'<text x="{left + w + 8:.1f}" y="{y + 22}" font-size="13" font-weight="600">{value:.1f}%</text>')
    out.append("</svg>")
    return "\n".join(out)


def main():
    if len(sys.argv) != 4:
        sys.exit('usage: python3 bench/plot_profile.py <perf.data> <out.svg> "<title>"')
    totals = load_groups(sys.argv[1])
    with open(sys.argv[2], "w") as f:
        f.write(render(totals, sys.argv[3]))
    for label, value in sorted(totals.items(), key=lambda r: -r[1]):
        print(f"{value:5.1f}%  {label}")


if __name__ == "__main__":
    main()
