# Lighthouse Feasibility Laboratory (`lighthouse-lab`)

Isolated Python laboratory for running Phase 0 technical feasibility experiments before production implementation begins.

## Purpose

- Verify Python runtime behavior, library compatibility, memory footprint, and reliability primitives on small synthetic datasets.
- Keep experimental scripts, prototypes, datasets, and benchmark results completely separate from future production code.

## Runtime Prerequisites

- `uv` package/project manager (`0.13.12` verified)
- `uv`-managed CPython `3.12.16` (pinned in `.python-version`)
- Do **not** use Microsoft Store `WindowsApps` Python aliases.

## Commands

Run all commands from `lighthouse-lab/`:

```powershell
# Synchronize virtual environment strictly from uv.lock
uv sync --locked

# Verify lockfile consistency
uv lock --check

# Run environment smoke and ingestion tests
uv run --locked pytest -q

# Generate deterministic Part 0.3 fixtures into datasets/generated/
uv run --locked python -m scripts.generate_ingestion_fixtures

# Run EXP-02A..EXP-02H and write results/exp-02-ingestion.json
uv run --locked python -m experiments.ingestion

# Run Part 0.4 processing, storage, and adaptive benchmarks (results/exp-03-processing-storage.json)
uv run --locked python -m experiments.benchmark_runner

# Run Part 0.5 reliability, crash-recovery, deletion, and worker experiments (results/exp-04-reliability.json)
uv run --locked python -m experiments.reliability_runner

# Run Ruff lint and format checks
uv run --locked ruff check .
uv run --locked ruff format --check .
```

## Directory Layout

- `experiments/` — Self-contained feasibility experiment scripts/notebooks
- `datasets/` — Temporary synthetic test data (gitignored by default; curated fixtures go in `datasets/fixtures/` if added later)
- `scripts/` — Helper scripts for generating synthetic inputs
- `tests/` — Laboratory smoke tests (`test_environment.py`)
- `results/` — Experiment output artifacts (gitignored)

## Policies

- **Dependencies**: `polars`, `fastexcel`, `xlsxwriter`, and `psutil` are installed alongside `pytest` and `ruff` for Phase 0.3 ingestion feasibility experiments. Do not install FastAPI, SQLAlchemy, or production frameworks until authorized.
- **Data policy**: Synthetic data only. Never place real personal, donor, or financial records in `lighthouse-lab/`.
- **Memory precautions**: Host RAM is ~7.69 GiB. Under the amended adaptive resource policy, fixed available-RAM cutoffs do not block correctness work or small experiments. Execute experiments sequentially in isolated child processes, start with small progressive sizes (`10`, `100`, `1,000` rows), and scale to `10,000+` rows only when observed RSS, runtime, and system headroom remain safe.
- **Current experiment status**: Parts 0.3 (`EXP-02A`–`02H`), 0.4 (`EXP-03A`–`03H`), and 0.5 (`EXP-04A`–`04H`) fixtures, runners, and automated tests are implemented. Generated datasets and JSON results (`results/exp-02-ingestion.json`, `results/exp-03-processing-storage.json`, `results/exp-04-reliability.json`) are gitignored; tracked summaries live in `../docs/EXPERIMENT_02_INGESTION_SUMMARY.md`, `../docs/EXPERIMENT_03_PROCESSING_STORAGE_SUMMARY.md`, `../docs/EXPERIMENT_04_RELIABILITY_SUMMARY.md`, and `../docs/PHASE_0_FEASIBILITY_DECISIONS.md`.
- **Current limitations**: `10,000`–`100,000` row scaling benchmarks remain deferred under adaptive memory headroom (`1,000` rows max benchmarked); `1,000,000` rows is deferred to a future milestone; crash tests cover Windows NTFS process termination rather than hardware power loss; cross-platform Linux/macOS behavior is untested.
- **Promotion rule**: Experimental findings become production decisions only after documented evidence passes review and is recorded in `../docs/TECHNICAL_DECISIONS.md`.

## Experiment Reporting Template

1. **Experiment identifier**: (e.g., `EXP-0.3-01`)
2. **Objective**:
3. **Hypothesis**:
4. **Environment**: (OS, CPU, available RAM, Python version, `uv` version)
5. **Dependencies**: (exact locked versions)
6. **Input configuration**: (synthetic dataset dimensions, file format, edge cases)
7. **Methodology**:
8. **Expected results**:
9. **Actual results**: (measured outputs only)
10. **Limitations**:
11. **Conclusion**:
12. **Architectural recommendation**:
