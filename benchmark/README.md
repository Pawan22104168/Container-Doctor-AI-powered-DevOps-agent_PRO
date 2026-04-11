# Diagnosis benchmark (Phase 2)

This folder holds the **repeatable evaluation** workflow from `docs/RND_IMPLEMENTATION_PLAN.md`.

## Layout

1. **`samples/*.json`** — labeled fixtures (`id`, `category`, `logs`, `ground_truth.root_cause_keywords`, …).
2. **`run_benchmark.py`** — validates all samples, prints `/api/ai/metrics` when the Doctor is up.

## Run

```bash
# Validate fixtures (no server required)
python3 benchmark/run_benchmark.py

# With Doctor running (optional)
DOCTOR_BASE_URL=http://localhost:8080 python3 benchmark/run_benchmark.py
```

Optional keyword check against a saved model output:

```bash
python3 benchmark/run_benchmark.py --eval-text /path/to/diagnosis.txt
```

## Quick metrics (manual)

```bash
curl -sS http://localhost:8080/api/ai/metrics | jq .
```

## Next steps

- Grow toward **30+** samples per R&D methodology.
- Wire **LLM diagnosis** + **rubric 0–5** scoring into `run_benchmark.py` and export CSV/JSON.
