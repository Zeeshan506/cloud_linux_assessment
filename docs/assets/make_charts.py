#!/usr/bin/env python3
"""Regenerates the two SVG charts in this folder from the numbers recorded in
specs/evidence/ and specs/phase3/capacity_analysis.md (no third-party packages)."""
import os
HERE = os.path.dirname(os.path.abspath(__file__))
C1, C2, TXT, GRID = "#c0504d", "#2f7d4f", "#222", "#ddd"

def bars(title, subtitle, rows, series, path, width=760, maxv=None, unit="", marker=None):
    left, top, bh, gap, right = 250, 70, 20, 12, 30
    maxv = maxv or max(v for r in rows for v in r[1] if v is not None) * 1.15
    n = len(series)
    h = top + len(rows) * (n * bh + gap + 8) + 50
    sx = lambda v: left + (width - left - right) * v / maxv
    o = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{h}" viewBox="0 0 {width} {h}" font-family="Helvetica,Arial,sans-serif" font-size="12">',
         f'<rect width="{width}" height="{h}" fill="white"/>',
         f'<text x="16" y="24" font-size="16" font-weight="bold" fill="{TXT}">{title}</text>',
         f'<text x="16" y="44" fill="#555">{subtitle}</text>']
    for i, (name, c) in enumerate(series):
        o.append(f'<rect x="{16 + i*190}" y="52" width="12" height="12" fill="{c}"/><text x="{34 + i*190}" y="62" fill="{TXT}">{name}</text>')
    y = top + 14
    for label, vals in rows:
        o.append(f'<text x="{left-8}" y="{y + n*bh/2 + 4}" text-anchor="end" fill="{TXT}">{label}</text>')
        for i, v in enumerate(vals):
            if v is None:
                continue
            col = series[i][1]
            o.append(f'<rect x="{left}" y="{y + i*bh}" width="{max(sx(v)-left,1)}" height="{bh-3}" fill="{col}"/>'
                     f'<text x="{sx(v)+5}" y="{y + i*bh + bh-7}" fill="{TXT}">{v:,}{unit}</text>')
        y += n * bh + gap + 8
    o.append(f'<line x1="{left}" y1="{top+4}" x2="{left}" y2="{y-6}" stroke="#888"/>')
    if marker:
        mv, ml = marker
        o.append(f'<line x1="{sx(mv)}" y1="{top}" x2="{sx(mv)}" y2="{y-4}" stroke="#1f4e9c" stroke-dasharray="5,4"/>'
                 f'<text x="{sx(mv)-4}" y="{y+14}" text-anchor="end" fill="#1f4e9c">{ml}</text>')
    o.append('</svg>')
    open(os.path.join(HERE, path), "w").write("\n".join(o))

# 50,000-operation incident, scanner 200 jobs/s, same workload, same oracle
bars("50,000-operation incident: Phase 1 vs Phase 2",
     "same workload and scanner (200 jobs/s); both missed 0 of 15,159 changed paths",
     [("busy responses from scanner", [7667, 0]),
      ("send attempts", [23883, 15479]),
      ("accepted duplicate jobs", [1057, 248])],
     [("Phase 1", C1), ("Phase 2 (final)", C2)], "benchmark_phase1_vs_phase2.svg", maxv=26000)

# capacity: accounts per instance at a 2 GB detector budget (specs/phase3/capacity_analysis.md)
bars("Capacity: accounts per detector instance (2 GB budget)",
     "assumptions: 2,250 files/account, 35% relevant, 500 dirs/account; see specs/phase3",
     [("memory, measured RSS factor 2.0", [1789]),
      ("memory, optimistic factor 1.7 (unverified)", [2104]),
      ("inotify, default 524,288 watches", [1049]),
      ("inotify, 1,048,576 watches (watch limit)", [2097]),
      ("inotify, 1,048,576 watches (memory-bound)", [1570])],
     [("accounts", "#1f4e9c")], "capacity_accounts.svg", maxv=2600, marker=(2000, "original target: 2,000 accounts"))
print("ok")
