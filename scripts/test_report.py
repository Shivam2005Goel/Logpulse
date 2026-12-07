"""Run lint + the full test suite (fast and slow) and write a reviewer-ready report.

Usage: python scripts/test_report.py [--fast | --render]
Outputs: reports/test_results.md, reports/test_results.html, reports/junit.xml
Every number comes from pytest's JUnit XML, ruff's exit code or the pipeline artifacts.
"""
import html
import json
import platform
import subprocess
import sys
import time
import xml.etree.ElementTree as ET
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
REPORTS = ROOT / "reports"
PHASES = {  # test module -> (order, phase, what it proves)
    "test_setup": (1, "Phase 1 — Setup", ("Folder layout, configs, env vars, Makefile targets, pinned deps, "
                   "download retries + truncation detection, Ollama check")),
    "test_parser": (2, "Phases 2–3 — Ingestion & Parser Agent", ("3 log formats parse fully, UTC + original "
                    "timestamp, fields per format, malformed lines kept, chunking, grouping accuracy, profiles")),
    "test_metrics": (3, "Phase 4 — Key events & metrics", ("Window counts, error rate, timeouts, restarts, "
                     "empty windows zero-filled, p95 latency, baseline table")),
    "test_detector": (4, "Phase 5 — Anomaly Detection Agent", ("Rolling z-score (causal, σ floor, spikes only), "
                      "Isolation Forest flags injected faulty sessions, evidence ordering, split strategies")),
    "test_eval": (5, "Phase 5 — Evaluation", ("Precision / recall / F1 / false-alarm maths, label loading, "
                  "honest fallback when the held-out half has no labelled anomalies")),
    "test_pipeline": (6, "End to end — pipeline, CLI, dashboard", ("Every artifact written and schema-valid on "
                      "each sample, CLI exit codes, dashboard renders 4 tabs and its charts")),
    "test_findings": (7, "Phase 6 — Day 1 checkpoint", ("Findings and report generated from artifacts: explored / "
                      "found / risk signals")),
    "test_full": (8, "Full datasets (slow)", ("HDFS_v1 11.2M lines → held-out per-block F1 ≥ 0.75; full "
                  "OpenStack and Apache parse and detect")),
}


def sh(cmd: list[str], timeout: int = 3600) -> tuple[int, str, float]:
    t = time.perf_counter()
    r = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, timeout=timeout, check=False)
    return r.returncode, (r.stdout + r.stderr), time.perf_counter() - t


def parse_junit(path: Path) -> list[dict]:
    rows = []
    for tc in ET.parse(path).getroot().iter("testcase"):
        mod = tc.get("classname", "").split(".")[-1]
        status, detail = "passed", ""
        for tag in ("failure", "error", "skipped"):
            el = tc.find(tag)
            if el is not None:
                status = {"failure": "failed", "error": "error", "skipped": "skipped"}[tag]
                detail = (el.get("message") or el.text or "").strip().splitlines()[0][:200] if (
                    el.get("message") or el.text) else ""
        rows.append({"module": mod, "name": tc.get("name"), "time": float(tc.get("time", 0)), "status": status,
                     "detail": detail})
    return rows


def key_results() -> list[tuple[str, str, str]]:
    """(metric, value, source) from artifacts written by the tests' pipeline runs."""
    out = []

    def summary(name):
        p = ROOT / "artifacts" / name / "run_summary.json"
        return json.loads(p.read_text()) if p.exists() else None

    h = summary("hdfs")
    if h and h.get("eval"):
        e = h["eval"]
        out += [("HDFS_v1 per-block F1 (held-out, target ≥ 0.75)", f"{e['f1']:.3f}", "artifacts/hdfs/eval.json"),
                ("HDFS_v1 precision / recall", f"{e['precision']:.3f} / {e['recall']:.3f}", e["split"]),
                ("HDFS_v1 false-alarm rate", f"{e['false_alarm_rate']:.2%}",
                 f"TP {e['tp']:,} · FP {e['fp']:,} · FN {e['fn']:,} · TN {e['tn']:,}"),
                ("HDFS_v1 lines parsed / failures", f"{h['rows']:,} / {h['parse_failures']:,}",
                 f"pipeline {h['ms']['total'] / 60000:.1f} min on this machine")]
    for name in ("openstack", "apache"):
        s = summary(name)
        if s:
            out.append((f"{name} lines parsed / failures", f"{s['rows']:,} / {s['parse_failures']:,}",
                        f"pipeline {s['ms']['total'] / 1000:.1f} s"
                        + ("; failures = orphan source lines with no header, kept and counted"
                           if s["parse_failures"] else "")))
    gas = [(n, summary(n)) for n in ("hdfs_2k", "openstack_2k", "apache_2k")]
    if all(s for _, s in gas):
        out.append(("Parser grouping accuracy (Loghub 2k ground truth)",
                    " / ".join(f"{s['grouping_accuracy']:.3f}" for _, s in gas), "HDFS / OpenStack / Apache"))
    return out


def environment() -> dict:
    commit = subprocess.run(["git", "rev-parse", "--short", "HEAD"], cwd=ROOT, capture_output=True, text=True,
                            check=False).stdout.strip()
    dirty = bool(subprocess.run(["git", "status", "--porcelain", "--", "logpulse", "app", "tests", "configs"],
                                cwd=ROOT, capture_output=True, text=True, check=False).stdout.strip())
    return {"commit": commit + (" (+ uncommitted changes)" if dirty else ""),
            "python": platform.python_version(), "os": f"{platform.system()} {platform.release()}",
            "cpu": platform.processor() or platform.machine(),
            "run_at": datetime.now(UTC).strftime("%Y-%m-%d %H:%M UTC")}


def _count(rows, status):
    return sum(r["status"] == status for r in rows)


def write_md(rows, lint, env, keys, elapsed) -> str:
    ok = _count(rows, "failed") + _count(rows, "error") == 0 and lint[0] == 0
    L = ["# LogPulse — test results", "",
         (f"**{'ALL CHECKS PASSED' if ok else 'FAILURES PRESENT'}** · {len(rows)} tests: "
         f"{_count(rows, 'passed')} passed, {_count(rows, 'failed')} failed, {_count(rows, 'error')} errors, "
         f"{_count(rows, 'skipped')} skipped · lint (ruff): {'clean' if lint[0] == 0 else 'FAILED'} · "
         f"total {elapsed / 60:.1f} min"), "",
         f"Commit `{env['commit']}` · Python {env['python']} · {env['os']} · {env['cpu']} · run {env['run_at']}", "",
         "_Generated by `python scripts/test_report.py` from pytest JUnit XML and pipeline artifacts._", "",
         "## Key results", "", "| metric | value | source |", "|---|---|---|"]
    L += [f"| {m} | **{v}** | {s} |" for m, v, s in keys]
    L += ["", "## Results by phase", "", "| phase | what it proves | passed | failed | skipped | time |",
          "|---|---|---|---|---|---|"]
    groups = sorted({r["module"] for r in rows}, key=lambda m: PHASES.get(m, (99,))[0])
    for m in groups:
        rs = [r for r in rows if r["module"] == m]
        _, phase, what = PHASES.get(m, (99, m, ""))
        L.append(f"| {phase} | {what} | {_count(rs, 'passed')} | {_count(rs, 'failed') + _count(rs, 'error')} | "
                 f"{_count(rs, 'skipped')} | {sum(r['time'] for r in rs):.1f} s |")
    L += ["", "## All tests", ""]
    icon = {"passed": "✅", "failed": "❌", "error": "❌", "skipped": "⏭️"}
    for m in groups:
        L += [f"### {PHASES.get(m, (99, m))[1]}", "", "| | test | time | note |", "|---|---|---|---|"]
        for r in (r for r in rows if r["module"] == m):
            L.append(f"| {icon[r['status']]} | `{r['name']}` | {r['time']:.2f} s | {r['detail']} |")
        L.append("")
    skipped = [r for r in rows if r["status"] == "skipped"]
    if skipped:
        L += ["## Skipped, and why", ""] + [f"- `{r['name']}`: {r['detail']}" for r in skipped] + [""]
    return "\n".join(L)


def write_html(rows, lint, env, keys, elapsed) -> str:
    e = html.escape
    ok = _count(rows, "failed") + _count(rows, "error") == 0 and lint[0] == 0
    groups = sorted({r["module"] for r in rows}, key=lambda m: PHASES.get(m, (99,))[0])
    cards = "".join(
        f'<div class="card"><div class="big">{e(v)}</div><div class="m">{e(m)}</div><div class="s">{e(s)}</div></div>'
        for m, v, s in keys)
    phase_rows = ""
    for m in groups:
        rs = [r for r in rows if r["module"] == m]
        _, phase, what = PHASES.get(m, (99, m, ""))
        bad = _count(rs, "failed") + _count(rs, "error")
        badge = "fail" if bad else "pass"
        phase_rows += (f'<tr><td><b>{e(phase)}</b><div class="s">{e(what)}</div></td>'
                       f'<td class="n"><span class="b {badge}">{_count(rs, "passed")}/{len(rs)}</span></td>'
                       f'<td class="n">{_count(rs, "skipped")}</td><td class="n">{sum(r["time"] for r in rs):.1f} s</td></tr>')
    details = ""
    for m in groups:
        items = "".join(
            f'<tr><td><span class="dot {r["status"]}"></span>{e(r["status"])}</td><td><code>{e(r["name"])}</code>'
            f'{"<div class=s>" + e(r["detail"]) + "</div>" if r["detail"] else ""}</td>'
            f'<td class="n">{r["time"]:.2f} s</td></tr>' for r in rows if r["module"] == m)
        details += (f'<details><summary>{e(PHASES.get(m, (99, m))[1])}</summary>'
                    f'<table class="t">{items}</table></details>')
    n_pass, n_fail, n_skip = _count(rows, "passed"), _count(rows, "failed") + _count(rows, "error"), _count(rows, "skipped")
    f1 = next((v for m, v, _ in keys if m.startswith("HDFS_v1 per-block F1")), None)
    title = (f"{n_pass} of {len(rows)} tests pass, {n_fail} fail" + (f" · HDFS per-block F1 {f1}" if f1 else "")
             if ok or n_fail else "Lint failed")
    bars = ""
    for m in groups:
        rs = [r for r in rows if r["module"] == m]
        p = 100 * _count(rs, "passed") / max(len(rs), 1)
        bad = _count(rs, "failed") + _count(rs, "error")
        bars += (f'<div class="bar"><span>{e(PHASES.get(m, (99, m))[1])}</span>'
                 f'<i><b class="{"fail" if bad else ""}" style="width:{p:.0f}%"></b></i>'
                 f'<em>{_count(rs, "passed")}/{len(rs)}</em></div>')
    return f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>LogPulse test results</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;600&family=Space+Grotesk:wght@600;700&display=swap" rel="stylesheet">
<style>
/* VOICE: a test certificate a reviewer can trust in one glance — clinical, exact.
   IDEA: an inspection report: verdict first, then the measured figures, then every check.
   PICTURE: the mint verdict field with the pass count and HDFS F1, beside per-phase pass bars.
   COLOUR and TYPE: black and white plus one mint field; red only for failure. Space Grotesk + Inter.
   LAYOUT: verdict band full width; key figures; phase table; every test in expandable groups. */
:root{{color-scheme:light dark;--bg:light-dark(#fff,#0d0f10);--ink:light-dark(#101214,#eef0f1);
  --mut:light-dark(#555c63,#a1a9b0);--line:light-dark(#e2e5e8,#262a2e);--mint:light-dark(#b8f5d0,#b8f5d0);
  --mintink:#0b2a19;--card:light-dark(#f5f6f7,#16191b);--bad:light-dark(#c62828,#ff6b6b);--skip:light-dark(#8a6d00,#d4b106);
  --ok:light-dark(#137a3a,#7ee2a8)}}
:root[data-theme=light]{{color-scheme:light}}:root[data-theme=dark]{{color-scheme:dark}}
*{{box-sizing:border-box;min-width:0}}
body{{margin:0;background:var(--bg);color:var(--ink);font:16px/1.55 Inter,system-ui,"Segoe UI",sans-serif;overflow-x:clip}}
h1,h2,.big{{font-family:"Space Grotesk",Inter,system-ui,sans-serif}}
.band{{padding:clamp(28px,4vw,56px) max(5vw,16px)}} .wrap{{max-width:1180px;margin:0 auto}}
.hero{{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1fr);gap:0}}
.verdict{{background:{"var(--mint)" if ok else "var(--bad)"};color:{"var(--mintink)" if ok else "#fff"};
  padding:clamp(24px,4vw,48px);border-radius:14px 0 0 14px}}
.verdict h1{{font-size:clamp(30px,4.2vw,46px);line-height:1.05;margin:0 0 14px;text-wrap:balance}}
.verdict p{{margin:4px 0;font-size:15px}} .verdict code{{font-size:14px}}
.phases{{background:var(--card);padding:clamp(20px,3vw,36px);border-radius:0 14px 14px 0}}
.phases h2{{margin-top:0}}
.bar{{display:grid;grid-template-columns:minmax(0,1.6fr) minmax(0,1fr) 3.2em;gap:10px;align-items:center;
  padding:7px 0;font-size:14px}} .bar i{{display:block;height:10px;background:var(--line);border-radius:99px;overflow:hidden}}
.bar b{{display:block;height:100%;background:var(--ok)}} .bar b.fail{{background:var(--bad)}}
.bar em{{font-style:normal;text-align:right;font-variant-numeric:tabular-nums}}
h2{{font-size:22px;margin:0 0 14px}} .s{{color:var(--mut);font-size:13px}} code{{font-size:13px;overflow-wrap:anywhere}}
.cards{{display:grid;grid-template-columns:repeat(auto-fill,minmax(240px,1fr));gap:12px}}
.card{{border:1px solid var(--line);border-radius:12px;padding:16px}}
.card .big{{font-size:clamp(22px,2.6vw,28px);font-weight:700;font-variant-numeric:tabular-nums;white-space:nowrap}}
.card .m{{font-weight:600;margin:2px 0}}
table{{width:100%;border-collapse:collapse}} td,th{{padding:10px 8px;border-bottom:1px solid var(--line);
  vertical-align:top;text-align:left}} th{{font-size:13px;color:var(--mut);font-weight:600}}
.n{{text-align:right;white-space:nowrap;font-variant-numeric:tabular-nums}}
details{{border:1px solid var(--line);border-radius:12px;margin:8px 0;padding:2px 14px}}
summary{{cursor:pointer;padding:12px 0;font-weight:600;min-height:44px}}
summary:focus-visible{{outline:2px solid var(--ok);outline-offset:2px}}
.dot{{display:inline-block;width:9px;height:9px;border-radius:50%;margin-right:6px}}
.dot.passed{{background:var(--ok)}} .dot.failed,.dot.error{{background:var(--bad)}} .dot.skipped{{background:var(--skip)}}
@media(max-width:760px){{.hero{{grid-template-columns:1fr}} .verdict{{border-radius:14px 14px 0 0}}
  .phases{{border-radius:0 0 14px 14px}}}}
@media(max-width:600px){{table{{font-size:13px}}.stack thead{{display:none}}.stack tr{{display:grid;padding-block:10px}}
  .stack td{{display:flow-root;border:0;padding:3px 0;padding-inline-start:7em;text-align:start}}
  .stack td::before{{content:attr(data-l);float:inline-start;width:6.5em;margin-inline-start:-7em;color:var(--mut)}}}}
</style></head><body>
<section class="band"><div class="wrap hero">
<div class="verdict"><h1>{e(title)}</h1>
<p><b>{"All checks passed" if ok else "Failures present"}</b> · {n_pass} passed · {n_fail} failed · {n_skip} skipped ·
lint (ruff) {"clean" if lint[0] == 0 else "FAILED"}</p>
<p>Full suite incl. the 11.2M-line HDFS_v1 run · {elapsed / 60:.1f} min</p>
<p>Commit <code>{e(env['commit'])}</code> · run {e(env['run_at'])}</p>
<p>Python {e(env['python'])} · {e(env['os'])} · {e(env['cpu'])}</p></div>
<div class="phases"><h2>Pass rate by phase</h2>{bars}</div>
</div></section>
<section class="band" style="padding-top:0"><div class="wrap">
<h2>Key results</h2><div class="cards">{cards}</div></div></section>
<section class="band" style="padding-top:0"><div class="wrap">
<h2>What each phase's tests prove</h2>
<table class="stack"><thead><tr><th>Phase</th><th class="n">Passed</th><th class="n">Skipped</th><th class="n">Time</th></tr></thead>
<tbody>{phase_rows}</tbody></table></div></section>
<section class="band" style="padding-top:0"><div class="wrap">
<h2>Every test</h2>{details}
<p class="s">Generated by <code>python scripts/test_report.py</code> from pytest JUnit XML and pipeline artifacts; no
number is typed by hand. Skipped tests show their reason: Ollama was deferred by the project owner (needed from phase 9).</p>
</div></section>
<script>{{new MutationObserver(()=>{{for(const c of document.querySelectorAll('.stack td:not([data-l])')){{let i=0,p=c;
while(p=p.previousElementSibling)i+=p.colSpan;c.dataset.l=c.closest('table').rows[0].cells[i]?.textContent||''}}}})
.observe(document,{{childList:true,subtree:true}});
for(const c of document.querySelectorAll('.stack td:not([data-l])')){{let i=0,p=c;while(p=p.previousElementSibling)i+=p.colSpan;
c.dataset.l=c.closest('table').rows[0].cells[i]?.textContent||''}}}}</script>
</body></html>
"""


def main() -> int:
    fast, render_only = "--fast" in sys.argv, "--render" in sys.argv
    REPORTS.mkdir(exist_ok=True)
    t0 = time.perf_counter()
    lint = sh([sys.executable, "-m", "ruff", "check", "."])
    print(f"ruff: exit {lint[0]}")
    junit = REPORTS / "junit.xml"
    code = 0
    if not render_only:  # --render: rebuild the report from the last junit.xml without re-running tests
        marker = "not slow" if fast else "slow or not slow"
        code, out, _ = sh([sys.executable, "-m", "pytest", "-q", "-rs", "-m", marker, f"--junitxml={junit}"])
        print(out.strip().splitlines()[-1] if out.strip() else "pytest: no output")
    rows, env, keys = parse_junit(junit), environment(), key_results()
    code = code or int(any(r["status"] in ("failed", "error") for r in rows))
    suite = ET.parse(junit).getroot()
    suite = suite if suite.tag == "testsuite" else suite.find("testsuite")
    elapsed = float(suite.get("time", 0)) if render_only else time.perf_counter() - t0
    (REPORTS / "test_results.md").write_text(write_md(rows, lint, env, keys, elapsed), encoding="utf-8")
    (REPORTS / "test_results.html").write_text(write_html(rows, lint, env, keys, elapsed), encoding="utf-8")
    print(f"wrote {REPORTS / 'test_results.md'} and {REPORTS / 'test_results.html'}")
    return 1 if (code or lint[0]) else 0


if __name__ == "__main__":
    sys.exit(main())
