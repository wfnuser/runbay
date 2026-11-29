#!/usr/bin/env bash
# L3 A/B control driver: identical rescue workload under FIFO shadow vs
# score-based Active scheduling. Answers the review's "does the policy beat
# the baseline" question, which l3_active.sh alone cannot (it has no control).
#
# Each arm gets its own state dir + workspace + port so TTL/cache state from
# one arm cannot leak into the other. Runs sequentially to avoid competing for
# API rate limits and worker slots. Only the scheduler mode differs:
#   control = shadow  -> FIFO dispatch, AIMD frozen, no reject enforcement
#   treatment = active -> pick_best scoring, AIMD gate, enforced decisions
#
# Usage (WSL2):
#   export RUNBAY_LLM_API_KEY=sk-...
#   SMOKE=1 ./beta-bench/scripts/l3_ab.sh   # 3 candidates/arm, pipeline check
#   ./beta-bench/scripts/l3_ab.sh           # 30 candidates/arm, ~16 min total
#
# Tunables: N_CLUSTERS N_BG N_FG_FILL L3_RESCUE_TARGET_REM_S
#           L3_RESCUE_POLL_S L3_RESCUE_WAIT_TIMEOUT_S
#           RUNBAY_AB_ROOT (default ~/.runbay-l3-ab holds both arms)
set -euo pipefail

: "${RUNBAY_LLM_API_KEY:?export RUNBAY_LLM_API_KEY=sk-... first}"

REPO_ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
ROOT="${RUNBAY_AB_ROOT:-$HOME/.runbay-l3-ab}"
DRIVER="$REPO_ROOT/beta-bench/scripts/l3_active.sh"
SMOKE="${SMOKE:-0}"
[[ "$SMOKE" == "1" ]] && ARM_N=3 || ARM_N="${N_CLUSTERS:-30}"

mkdir -p "$ROOT"
echo "== L3 A/B: shadow (FIFO control) vs active (policy treatment) =="
echo "   candidates per arm: $ARM_N   root: $ROOT"
echo

# A stale daemon on either port would silently serve the wrong arm's traffic.
for p in 7318 7319; do
  if curl -sS --noproxy '*' --max-time 1 "http://127.0.0.1:$p/health" >/dev/null 2>&1; then
    echo "FATAL: port $p is already serving; kill the old daemon before A/B" >&2
    exit 1
  fi
done

run_arm() { # $1 mode  $2 port
  local mode="$1" port="$2" started
  started="$(date +%s)"
  printf '%s' "$started" > "$ROOT/start-$mode.ts"
  echo "----- arm: $mode (port $port), started ts=$started -----"
  # Force full workload in both arms; an inherited SMOKE=1 would invalidate
  # the n>=30 acceptance check. N_CLUSTERS keeps ARM_N and the driver in sync.
  SMOKE=0 \
  N_CLUSTERS="$ARM_N" \
  RUNBAY_L3_MODE="$mode" \
  RUNBAY_L3_STATE="$ROOT/state-$mode" \
  RUNBAY_L3_WS="$ROOT/ws-$mode" \
  RUNBAY_L3_PORT="$port" \
    "$DRIVER" 2>&1 | tee "$ROOT/run-$mode.log"
}

run_arm shadow 7318
run_arm active 7319

echo
echo "=================== A/B comparison ==================="
python3 - "$ROOT" "$ARM_N" <<'PY'
import json, math, sys
from pathlib import Path

root, n_expected = Path(sys.argv[1]), int(sys.argv[2])
WIN = 35.0
# Each arm's state dir may be reused on a rerun. Scope rows to this invocation
# exactly like l3_active.sh's own report does.
starts = {m: float((root / f"start-{m}.ts").read_text().strip())
          for m in ("shadow", "active")}

def wilson_lower(k, n, z=1.96):
    if n == 0: return 0.0
    p = k / n; z2 = z*z
    denom = 1 + z2/n
    center = p + z2/(2*n)
    margin = z*math.sqrt(p*(1-p)/n + z2/(4*n*n))
    return max(0.0, (center-margin)/denom)

def p95(values):
    if not values: return 0.0
    v = sorted(values)
    return v[round((len(v)-1) * 0.95)]

def collect(mode):
    ledger = root / f"state-{mode}" / "scheduler" / "decisions.jsonl"
    decisions, actuals, dispatches = {}, {}, {}
    if ledger.exists():
        for line in ledger.read_text(errors="replace").splitlines():
            try: v = json.loads(line)
            except json.JSONDecodeError: continue
            if float(v.get("ts", 0)) < starts[mode] - 1: continue
            rid = v.get("run_id", "")
            if not rid: continue
            if v.get("kind") == "decision": decisions[rid] = v
            elif v.get("kind") == "actual": actuals[rid] = v
            elif v.get("kind") == "dispatch": dispatches[rid] = v
    cands = [rid for rid, d in decisions.items()
             if isinstance(d.get("rem_ttl_pred"), (int, float))
             and 0 < d["rem_ttl_pred"] <= WIN]
    hits = sum(1 for rid in cands if (actuals.get(rid) or {}).get("actual_hit"))
    bg = [(rid, a) for rid, a in actuals.items()
          if str(a.get("cluster", "")).startswith("bg")]
    starved = [rid for rid, a in bg
               if a.get("queue_wait_actual", 0.0) + (a.get("defer_wait_actual") or 0.0) > 40.0]
    reasons = {}
    for d in decisions.values():
        r = d.get("reason", "none"); reasons[r] = reasons.get(r, 0) + 1
    # Hard guardrails surface at dispatch time, not admission time. Shadow
    # (FIFO) has none; active should show ceiling/bg_reserved if L2 fires.
    disp_reasons = {}
    for v in dispatches.values():
        r = v.get("reason", "none"); disp_reasons[r] = disp_reasons.get(r, 0) + 1
    forced = sum(disp_reasons.get(r, 0)
                 for r in ("ceiling", "bg_reserved", "expiry_escalation"))
    # A reject decision is only user-visible when it is *enforced*: in Shadow
    # the run still executes and writes an actual row. Counting all reject
    # decisions as failures mislabels Shadow's advisory rejects. Only
    # admit/defer decisions without an actual are genuine orphans (#4 fix).
    reject_decisions = [rid for rid, d in decisions.items()
                        if d.get("decision") == "reject"]
    enforced_rejects = [rid for rid in reject_decisions if rid not in actuals]
    executed = {rid for rid, d in decisions.items() if d.get("decision") != "reject"}
    waits = [a.get("queue_wait_actual", 0.0) + (a.get("defer_wait_actual") or 0.0)
             for a in actuals.values()]
    return {
        "n": len(cands), "hits": hits,
        "rate": hits/len(cands) if cands else 0.0,
        "wilson": wilson_lower(hits, len(cands)),
        "bg": len(bg), "starved": len(starved),
        "reasons": reasons, "disp_reasons": disp_reasons, "forced": forced,
        "submits": len(decisions),
        "reject_decisions": len(reject_decisions),
        "enforced_rejects": len(enforced_rejects),
        "reject_rate": len(enforced_rejects)/len(decisions) if decisions else 0.0,
        "wait_p95": p95(waits),
        "orphan_decision": len(executed - set(actuals)),
    }

s = collect("shadow"); a = collect("active")
print(f"scope: shadow ts>={starts['shadow']:.0f}, active ts>={starts['active']:.0f}")
print(f"{'metric':<28}{'shadow(FIFO)':>16}{'active(policy)':>16}{'delta':>12}")
print("-"*72)
def row(name, sv, av, fmt="{:.1%}"):
    d = av - sv
    print(f"{name:<28}{fmt.format(sv):>16}{fmt.format(av):>16}{('+' if d>=0 else '')+fmt.format(d):>12}")
row("rescue candidates", s["n"], a["n"], "{:d}")
row("rescue hit rate", s["rate"], a["rate"])
row("rescue Wilson95 lower", s["wilson"], a["wilson"])
row("background jobs", s["bg"], a["bg"], "{:d}")
row("starved (>40s)", s["starved"], a["starved"], "{:d}")
row("reject decisions (log)", s["reject_decisions"], a["reject_decisions"], "{:d}")
row("enforced 429 (no actual)", s["enforced_rejects"], a["enforced_rejects"], "{:d}")
row("429 rate", s["reject_rate"], a["reject_rate"])
row("wait p95 (s)", s["wait_p95"], a["wait_p95"], "{:.1f}")
row("orphan admit/defer", s["orphan_decision"], a["orphan_decision"], "{:d}")

row("guardrail dispatch", s["forced"], a["forced"], "{:d}")
print(f"\nshadow reasons (admission): {s['reasons']}")
print(f"active reasons (admission): {a['reasons']}")
print(f"shadow reasons (dispatch):  {s['disp_reasons']}")
print(f"active reasons (dispatch):  {a['disp_reasons']}")

print("\n--- verdict ---")
checks = []
checks.append(("two arms have candidates", s["n"] > 0 and a["n"] > 0))
checks.append(("both arms >= expected n", s["n"] >= n_expected and a["n"] >= n_expected))
checks.append(("active rescue >= 95%", a["rate"] >= 0.95))
checks.append(("active beats shadow (>=)", a["rate"] >= s["rate"]))
checks.append(("active starvation == 0", a["starved"] == 0 and a["bg"] > 0))
checks.append(("no orphan admit/defer", s["orphan_decision"] == 0 and a["orphan_decision"] == 0))
for label, ok in checks:
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
verdict = "PASS" if all(ok for _, ok in checks) else "FAIL"
print(f"\nA/B verdict: {verdict}")
print("Note: single-run comparison; the data shows association, not a")
print("      statistically powered causal effect. Interpret rates with Wilson bounds.")
print("      429 rate and wait p95 are reported, not judged (no SLO configured).")
PY
echo
echo "raw ledgers: $ROOT/state-{shadow,active}/scheduler/decisions.jsonl"
echo "arm logs:    $ROOT/run-{shadow,active}.log"
