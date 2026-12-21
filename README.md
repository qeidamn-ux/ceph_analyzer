# Ceph Analyzer

A comprehensive, offline diagnostic framework for [Ceph](https://ceph.io/) storage clusters.
Collects JSON snapshots from a live cluster, runs 30+ analysis modules, computes
a health score (0-100), and produces correlated diagnoses via 20 fact-based rules.

Designed for **Kubernetes (Rook)** and **cephadm / bare-metal** deployments,
with deep coverage of CephFS, MDS, OSD, MON, CRUSH, pools, and capacity.

---

## Features

- **30+ analysis modules** covering OSD, PG, MON, MGR, CRUSH, pools, capacity,
  performance, CephFS/MDS, Kubernetes pod scheduling, and more.
- **20 correlation rules (R1-R20)** that cross-reference normalized facts to
  produce root-cause diagnoses with confidence scores and evidence.
- **Historical trend analysis** — compare snapshots over time, track MDS trim
  backlog, deadlock age, and capacity growth.
- **Scoring engine** — single 0-100 score with primary + weighted-secondary
  aggregation; suitable for CI gates (`--fail-under`).
- **Zero runtime dependencies** — pure Python 3.9+ standard library.
- **Defensive parsing** — every module handles missing or malformed JSON
  gracefully; no crash on partial snapshots.
- **Reef / Squid compatible** — handles format differences across Ceph versions.

---

## Quick Start

### 1. Collect data from a live cluster

```bash
# Automated (cron-friendly, auto-detects ceph/cephadm/rook/podman/docker)
./collect.sh

# Manual mode — prints commands to copy-paste on the cluster
./collect.sh --manual
```

The collector writes JSON files to `data/history/<YYYYMMDD_HHMMSS>/` and
updates the `data/latest_run` symlink.

### 2. Run the analyzer

```bash
# Text report
python3 analyze.py

# JSON output (machine-readable)
python3 analyze.py --json

# Custom snapshot directory
python3 analyze.py --data-dir /path/to/snapshot

# CI gate: exit code 4 if score < 80
python3 analyze.py --fail-under 80

# Save correlation diagnoses to a separate file
python3 analyze.py --diagnosis-json /tmp/diagnosis.json
```

### 3. Historical analysis

```bash
# Compare last 10 snapshots (default)
python3 history_analyze.py

# Last 20 snapshots
python3 history_analyze.py 20

# Incident tracking (MDS trim/deadlock/mon scheduling)
python3 history_analyze.py --incident

# OSD utilization report
python3 history_analyze.py --osd-status

# Export metrics to CSV
python3 history_analyze.py --export
```

---

## Sample Output

```
Input directory: data/latest_run

=== HEALTH ===
  [OK] Cluster health: HEALTH_OK

=== OSD ===
  [OK] 12 OSDs: 12 up, 12 in

=== PG ===
  [OK] 256 PGs: 256 active+clean

=== CRUSH ===
  [OK] CRUSH topology balanced across 3 hosts

...

SCORE: 95/100

=== DIAGNOSIS ===
  No active diagnoses.
```

---

## Architecture

```
collect.sh           Data collection (45+ JSON files)
    |
    v
data/latest_run/     Current snapshot
data/history/        Historical snapshots (30-day retention)
    |
    v
core/loader.py       Load & validate JSON
core/facts.py        Normalize into structured facts
core/scoring.py      Aggregate risk (primary + 25% secondary)
core/correlator.py   20 diagnosis rules (R1-R20)
core/report.py       Console / JSON output
    |
    v
modules/             30+ analysis modules (each returns risk 0-100)
```

Each module exposes an `analyze(data) -> dict` function returning:

```python
{
    "name": "MODULE_NAME",
    "risk": 0,  # 0-100
    "messages": [...],  # human-readable findings
    "suggestions": [...],  # remediation steps
    "signals": {...},  # optional structured findings for correlation rules
}
```

For the full architecture reference, see [docs/architecture.md](docs/architecture.md).

---

## Project Structure

```
ceph_analyzer/
├── analyze.py              # Main entry point (current snapshot)
├── history_analyze.py      # Historical trend analysis
├── collect.sh              # Data collection script
├── core/                   # Framework core
│   ├── loader.py           # JSON loading & validation
│   ├── facts.py            # Fact normalization for correlations
│   ├── scoring.py          # Risk aggregation algorithm
│   ├── correlator.py       # Correlation engine (R1-R20)
│   └── report.py           # Output formatting
├── modules/                # Analysis modules (~40 files)
│   ├── health.py           # Overall cluster health
│   ├── osd.py              # OSD status
│   ├── pg.py               # Placement groups
│   ├── mon.py              # Monitor quorum
│   ├── crush.py            # CRUSH map topology
│   ├── mds_lock_deadlock.py # MDS lock deadlock detection
│   ├── ...                 # (see modules/ for full list)
│   └── _common.py          # Shared utilities
├── tests/                  # Test suite (pytest)
├── data/                   # Collected snapshots
│   ├── latest_run/         # Symlink to latest snapshot
│   └── history/            # Historical snapshots
└── docs/                   # Documentation
```

---

## Installation

```bash
# Clone
git clone <repository-url> ceph-analyzer
cd ceph-analyzer

# Install (editable, with dev dependencies)
pip install -e ".[dev]"

# Or just run directly (no install needed — zero dependencies)
python3 analyze.py --help
```

---

## Running Tests

```bash
# Run all tests
pytest

# With coverage
pytest --cov=core --cov=modules --cov-report=term-missing

# Single test file
pytest tests/test_core.py -v
```

---

## Using Sample Data

A synthetic sample snapshot is included for quick evaluation:

```bash
python3 analyze.py --data-dir data/sample
```

This uses fabricated data that mimics a healthy 12-OSD Ceph Reef cluster
with CephFS enabled. No real cluster data is included.

---

## Ceph Components Covered

| Component | Modules | Depth |
|-----------|---------|-------|
| OSD | osd, pg, crush, recovery, perf, rados, bluestore_slow_ops | Deep |
| MON | mon, clock, mon_scheduling | Deep |
| MGR | mgr, orchestrator | Medium |
| Pools | pool, pool_settings, capacity | Deep |
| CRUSH | crush | Deep |
| PG | pg, recovery | Deep |
| CephFS/MDS | cephfs, mds, mds_damage, mds_lock_deadlock, mds_replay_lag, mds_cache_trend, mds_session_anomaly, mds_pods | Deep |
| Kubernetes | csi_cephfs, mds_pods, mon_scheduling | Medium |
| Configuration | config, version, balancer | Light |

---

## Correlation Rules (R1-R20)

| Rule | Description |
|------|-------------|
| R1 | Single slow OSD with BlueStore alert |
| R2 | Multiple slow OSDs — shared bottleneck |
| R3 | Alert resolved (improving outlier) |
| R4 | Recovery blocked by nearfull OSD |
| R5 | PG inconsistencies in weak replica pools |
| R6 | Degraded PG with OSD out, no active recovery |
| R7 | Clock skew preventing MON quorum |
| R8 | Quorum loss with MON pod Pending |
| R9 | Quorum loss with K8s node NotReady |
| R10 | MGR unavailable blocking dependent modules |
| R11 | MON pod scheduling issues |
| R12 | MDS cache trend anomaly |
| R13 | MDS deadlock detected |
| R14 | MDS client session anomaly |
| R15 | Crash events correlated with log errors |
| R16 | Capacity trend analysis (historical) |
| R17 | Pool autoscale misconfiguration |
| R18 | Orchestrator daemon failures |
| R19 | NFS cluster without module enabled |
| R20 | Health status transition between snapshots |

Each rule also carries a runbook identifier (`RB-01` ... `RB-20`); see
[docs/runbooks.md](docs/runbooks.md) for the initial checks and actions.

---

## Exit Codes

| Code | Meaning |
|------|---------|
| 0 | Report produced successfully |
| 2 | Invalid arguments |
| 3 | At least one module or correlation rule raised an exception |
| 4 | Score below `--fail-under` threshold |

---

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines on adding modules,
writing tests, and submitting pull requests.

## Security

See [SECURITY.md](SECURITY.md) for the security policy and how to report
vulnerabilities. The collector redacts secrets from `auth.json` before
packaging snapshots.

## License

This project is licensed under the Apache License 2.0 — see [LICENSE](LICENSE).
