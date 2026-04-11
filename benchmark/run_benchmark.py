#!/usr/bin/env python3
"""
Phase 2 benchmark harness: validate labeled samples and report live Doctor metrics.

Extend with model calls + rubric scoring (see docs/RND_IMPLEMENTATION_PLAN.md §8).
"""
import argparse
import json
import os
import sys
import urllib.request
from pathlib import Path

BASE = os.environ.get("DOCTOR_BASE_URL", "http://localhost:8080").rstrip("/")
SAMPLES_DIR = Path(__file__).resolve().parent / "samples"


def load_samples():
    if not SAMPLES_DIR.is_dir():
        return []
    out = []
    for p in sorted(SAMPLES_DIR.glob("*.json")):
        try:
            with open(p, encoding="utf-8") as f:
                data = json.load(f)
            data["_file"] = p.name
            out.append(data)
        except Exception as e:
            print(f"WARN: skip {p}: {e}", file=sys.stderr)
    return out


def validate_sample(s):
    required = ("id", "category", "logs", "ground_truth")
    for k in required:
        if k not in s:
            return f"missing {k}"
    gt = s.get("ground_truth") or {}
    if not isinstance(gt.get("root_cause_keywords"), list):
        return "ground_truth.root_cause_keywords must be a list"
    return None


def keyword_coverage(diagnosis_text, keywords):
    """Simple overlap score 0.0–1.0 for benchmark iteration (not a full rubric)."""
    if not keywords:
        return None
    t = (diagnosis_text or "").lower()
    hits = sum(1 for k in keywords if k.lower() in t)
    return round(hits / len(keywords), 3)


def fetch_metrics():
    req = urllib.request.Request(f"{BASE}/api/ai/metrics", method="GET")
    with urllib.request.urlopen(req, timeout=15) as r:
        return json.loads(r.read().decode())


def main():
    parser = argparse.ArgumentParser(description="Container Doctor benchmark harness")
    parser.add_argument(
        "--eval-text",
        metavar="FILE",
        help="Optional path to a model diagnosis JSON/text file; scores keyword coverage vs samples[0]",
    )
    args = parser.parse_args()

    samples = load_samples()
    print(f"Samples loaded: {len(samples)} (from {SAMPLES_DIR})")
    errors = 0
    for s in samples:
        err = validate_sample(s)
        if err:
            print(f"  INVALID {s.get('_file')}: {err}")
            errors += 1
        else:
            print(f"  OK {s['id']:<12} [{s['category']}] {s.get('description', '')[:60]}")
    if errors:
        print(f"\nValidation errors: {errors}", file=sys.stderr)
        return 1

    if args.eval_text and samples:
        with open(args.eval_text, encoding="utf-8") as f:
            blob = f.read()
        try:
            parsed = json.loads(blob)
            text = json.dumps(parsed)
        except json.JSONDecodeError:
            text = blob
        kws = samples[0].get("ground_truth", {}).get("root_cause_keywords", [])
        cov = keyword_coverage(text, kws)
        print(f"\nKeyword coverage vs {samples[0]['id']}: {cov} (keywords={kws})")

    print(f"\nLive metrics ({BASE}/api/ai/metrics):")
    try:
        data = fetch_metrics()
        print(json.dumps(data, indent=2))
    except Exception as e:
        print(f"  (skip) {e}", file=sys.stderr)
        return 0
    return 0


if __name__ == "__main__":
    sys.exit(main())
