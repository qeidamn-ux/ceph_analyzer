# Architecture

This document describes the internal architecture of Ceph Analyzer.

---

## Data Flow

```
collect.sh
  |  Runs 45+ ceph/kubectl commands, writes JSON files
  v
data/latest_run/          (symlink to latest snapshot)
data/history/YYYYMMDD_HHMMSS/   (timestamped snapshots)
  |
  v
core/loader.py  -->  DataLoader.load_all()
  |                  Loads 45+ JSON files into a single dict
  |                  Handles missing files, malformed JSON, format variants
  |
  +---> 30+ Analysis Modules (modules/*.py)
  |       Each returns: { name, risk (0-100), messages, suggestions, signals? }
  |
  +---> core/facts.py  -->  build_facts()
  |       Normalizes raw data into structured facts
  |       (OSD latencies, PG states, capacity %, clock skew, etc.)
  |
  v
core/scoring.py  -->  ScoreEngine
  |  Aggregates module risks into a single 0-100 score
  |  Algorithm: primary risk (100%) + secondary risks (25% each)
  |
core/correlator.py  -->  Correlator.diagnose()
  |  Runs 20 rules (R1-R20) on normalized facts
  |  Produces diagnoses with confidence, evidence, action
  |  Does NOT modify module risks or score
  |
  v
core/report.py  -->  ReportBuilder
  |  Formats output for console (text) or machine (JSON)
  v
stdout / JSON file
```

---

## Core Components

### DataLoader (`core/loader.py`)

Responsible for loading all JSON files from a snapshot directory.

- `load_all()` returns a dict with 45+ keys, one per data source.
- Fixed files (e.g., `status.json`) map to fixed keys.
- Glob files (e.g., `damage_*.json`) are grouped into dicts keyed by
  the variable part (filesystem name, daemon name, pool name).
- Missing files return empty dicts/lists (never raises).
- `load_history_cache_status(history_dir)` loads up to 5 recent MDS
  cache snapshots for trend analysis.
- `load_history_context(history_dir)` loads historical data for
  correlation rules (R16, R20).

### ScoreEngine (`core/scoring.py`)

Aggregates per-module risks into a final cluster health score.

**Algorithm**:
- Each module belongs to an area (`MODULE_AREAS`): data, space, performance,
  cephfs, mon, management, configuration, events. `HEALTH` assigns each Ceph
  check to its own area.
- The risk of an area is the highest risk among its modules, so one OSD down,
  seen by six modules, counts once.
- The worst area counts in full, each other area 25%:
  `score = max(100 - worst - sum(others * 0.25), 0)`

The area names in the output are Italian (`dati`, `spazio`, `prestazioni`,
`cephfs`, `mon`, `gestione`, `configurazione`, `eventi`, `salute`). The JSON output
has them in `score_areas`, which says more than the single number. Known limit:
two independent faults in one area count as one.

Scores are not comparable with those of versions that summed all modules.

### Facts Normalizer (`core/facts.py`)

Transforms raw JSON data and module results into normalized facts
consumed by the correlation engine.

Key normalizations:
- OSD latencies (the higher of commit and apply: on BlueStore they are the same
  measurement), device models from `device_ids`, classes
- PG state counts, inconsistency totals
- Health check names and messages
- MON quorum members, clock skew values
- MDS daemon states, cache item counts
- Capacity utilization percentages

Constants:
- `NEARFULL = 85%`, `SKEW_THRESHOLD = 0.05` s (the default of
  `mon_clock_drift_allowed`)
- latency limits per class, warning/critical in ms: HDD 50/100, SSD 20/40,
  NVMe 10/25 (`LATENCY_LIMITS_MS` in `modules/_common.py`). These are working
  values of this project, not Ceph defaults.

The parsers of Ceph JSON live in `modules/_common.py` and are shared by modules and
facts, so a format is described in one place only.

### Correlator (`core/correlator.py`)

Runs 20 diagnosis rules (R1-R20) on normalized facts.

Design principles:
- **Facts-only**: rules read from the facts dict, never from raw JSON.
- **Read-only**: rules never modify module risks, scores, or data.
- **No side effects**: rules never execute commands or make network calls.
- **Graceful degradation**: each rule declares its `DATA_REQUIREMENTS`.
  If required data is missing, the rule returns `insufficient_data`
  instead of a false negative. Environment-specific rules return
  `not_applicable`, and an unexpected rule exception is reported as
  `error` without stopping the remaining rules.

Each diagnosis includes:
- `id`: rule identifier (`R1`, `R2`, ...)
- `title`: short description
- `status`: `matched`, `not_matched`, `insufficient_data`,
  `not_applicable` or `error`
- `severity`: `info`, `low`, `medium`, `high` or `critical`
- `confidence`: fixed a-priori weight of the rule, 0.0 to 1.0. It does not
  change with the evidence and is not a measured probability
- `evidence`: list of supporting facts
- `missing`: list of missing data fields or unavailable sources
- `recommended_action`: remediation suggestion for matched rules
- `runbook`: identifier `RB-xx` documented in
  [runbooks.md](runbooks.md)
- `reason` (for `not_applicable`) or `error` (for `error`) when applicable

The diagnosis object also exposes aggregate lists/counts in
`summary` (`matched`, `not_matched`, `insufficient_data`,
`not_applicable`, `errors`, `alert_candidates`) and top-level `errors`.

### ReportBuilder (`core/report.py`)

Formats the analysis results for output.

- **Text mode** (default): modules sorted by risk, suggestions, diagnosis
  section, risk per area, final score.
- **JSON mode** (`--json`): complete payload including framework
  version, score, all module results, and all diagnoses.

---

## Module Interface

Every module in `modules/` exposes:

```python
def analyze(data: dict) -> dict
```

**Input**: the full data dict from `DataLoader.load_all()`.

**Output**:
```python
{
    "name": "MODULE_NAME",  # uppercase identifier
    "risk": 0,  # 0 (healthy) to 100 (critical)
    "messages": [],  # human-readable findings (list of str)
    "suggestions": [],  # remediation steps (list of str)
    "signals": {},  # optional structured findings consumed by core/facts.py
}
```

Some modules accept extra arguments (e.g., `mds_cache_trend.analyze`
takes `history_cache_snapshots` as a second parameter).

Risk values follow these conventions:
- `0`: no issues detected
- `10-20`: informational / minor
- `30-40`: warning, attention needed
- `50-70`: significant problem
- `80-100`: critical, immediate action required

---

## Module Execution Order

Modules run in troubleshooting-priority order (defined in `analyze.py`):

1. **Overview**: health, bluestore_slow_ops
2. **CSI / CephFS**: cephfs, mds, mds_damage, mds_lock_deadlock,
   mds_replay_lag, mds_cache_trend, mds_session_anomaly, mds_pods,
   csi_cephfs, cephfs_state
3. **Core Storage**: osd, pg, crush, recovery, cluster_state
4. **Capacity**: pool, rados, capacity, pool_settings
5. **Performance**: perf, hardware
6. **Control Plane**: mon, mon_scheduling, mgr, clock, orchestrator
7. **Configuration**: version, config, balancer
8. **Events**: crash, ceph_log_analysis

---

## Historical Analysis

`history_analyze.py` operates on the `data/history/` directory:

- **Snapshot comparison** (`compare_snapshots`): tabular view of health,
  OSD count, PG states, capacity, crashes, MDS count across snapshots.
- **Incident tracking** (`incident_trend`): tracks MDS trim segment
  counts, deadlock ages, and MON scheduling across time with automatic
  delta calculation.
- **OSD status** (`osd_status_report`): per-OSD utilization breakdown
  with critical/warning/healthy categorization.
- **CSV export** (`export_csv`): all metrics for external analysis tools.

---

## Ceph Version Compatibility

The framework handles format differences between Ceph versions:

- **Reef**: PG stats at top level, `state_name` key, `pgs_by_state` list.
- **Squid**: PG stats nested under `pg_summary`, `name` key,
  `num_pg_by_state` list.
- Both formats are supported transparently by `modules/pg.py` and
  `history_analyze.py`.

---

## Deployment Detection

`collect.sh` auto-detects the Ceph environment in this order:

1. Native `ceph` binary (bare metal)
2. `cephadm shell` (containerized cephadm)
3. `kubectl exec` into rook-ceph-tools (Rook on Kubernetes)
4. `podman exec` into a ceph container
5. `docker exec` into a ceph container

Kubernetes pod data (MDS, MON, nodes) is collected only when the
detected transport is Rook (`kubectl` + `rook-ceph-tools`), to avoid
collecting unrelated pod data from other clusters.

If none of them answers, the collector looks for the admin socket of a local MON:
see "When the Cluster Does Not Answer" in [collector.md](collector.md).
