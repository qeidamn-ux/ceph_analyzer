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
  suggest a likely cause, with the evidence behind it. The `confidence` value
  is a fixed a-priori weight per rule, not a measured probability.
- **Historical trend analysis** — compare snapshots over time, track MDS trim
  backlog, deadlock age, and capacity growth.
- **Scoring engine** — risk per area (data, space, MON, CephFS, ...) and a single
  0-100 score; a fault seen by several modules of one area counts once.
- **Zero runtime dependencies** — pure Python 3.9+ standard library.
- **Defensive parsing** — every module handles missing or malformed JSON
  gracefully; no crash on partial snapshots.
- **Tested on Squid 19.2.3** — parsers are checked against real snapshots of a
  lab cluster. Reef formats are handled but not covered by real snapshots, and
  Tentacle and Umbrella are recognised only by version number.
- **Works when it matters** — reduced collection without MON quorum, and no
  waiting on a missing or hung MGR.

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

Shortened output for `tests/fixtures/snapshots/osd_down` (one OSD out of four
stopped). Modules with the highest risk come first.

```
=== Ceph Enterprise Weekly Report ===

[HEALTH] rischio 40
  - [HEALTH_WARN] OSD_DOWN: 1 osds down
  - [HEALTH_WARN] OSD_HOST_DOWN: 1 host (1 osds) down
...
[OSD] rischio 40
  - CRITICO: OSD DOWN: osd.3
...
=== CORRELAZIONI (Fase 3 — facts-only) ===

Regole valutate: 20; match: 0; ...

Rischio per area (la prima pesa per intero, le altre un quarto): dati 40, eventi 15
FINAL SCORE: 56/100
```

---

## Architecture

```
collect.sh           Data collection (45+ JSON files, secrets removed)
    |
    v
data/latest_run/     Current snapshot
data/history/        Historical snapshots (30-day retention)
    |
    v
core/loader.py       Load & validate JSON
core/facts.py        Normalize into structured facts
core/scoring.py      Risk per area, then 0-100 score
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
│   └── fixtures/snapshots/ # Anonymised lab snapshots, healthy and broken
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

## Trying It Without a Cluster

`tests/fixtures/snapshots/` holds ten anonymised snapshots of a Squid 19.2.3 lab
cluster, healthy and broken (see [its README](tests/fixtures/README.md)):

```bash
python3 analyze.py --no-history --data-dir tests/fixtures/snapshots/healthy
python3 analyze.py --no-history --data-dir tests/fixtures/snapshots/nfs_crash
```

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

Not covered: RBD, RGW and OpenStack client permissions; Rook OSD, MGR, CSI and
operator pods; the CephCluster resource.

---

## Correlation Rules (R1-R20)

| Rule | Description |
|------|-------------|
| R1 | Single slow OSD with BlueStore alert |
| R2 | Multiple slow OSDs — shared bottleneck |
| R3 | Slow op alert that is transient or already over |
| R4 | Recovery blocked by lack of space (`backfill_toofull`, `recovery_toofull`) |
| R5 | Inconsistent PGs on pools with reduced redundancy |
| R6 | Degraded PGs with an OSD out and no active recovery |
| R7 | Clock skew with one or more MONs out of quorum |
| R8 | MON out of quorum and its pod not scheduled (Rook) |
| R9 | MON out of quorum and Kubernetes node not Ready (Rook) |
| R10 | MGR unavailable or not answering |
| R11 | `CEPHADM_STRAY_HOST` false positive on Rook |
| R12 | MDS cache growing while journal trim is behind |
| R13 | Live client holding an MDS lock |
| R14 | CSI CephFS credentials without `mds` caps and failed mounts (Rook) |
| R15 | MDS crash after a restart or OOM |
| R16 | Capacity running out over several snapshots |
| R17 | Manual PG sizing not consistent with the autoscaler target |
| R18 | Daemon not restarted after a crash (cephadm) |
| R19 | NFS service present with the `nfs` MGR module off |
| R20 | HEALTH transition together with a latency jump |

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

See [docs/adding-modules.md](docs/adding-modules.md) for adding modules and
writing tests.

## Security

See [SECURITY.md](SECURITY.md) for the security policy and how to report
vulnerabilities. The collector removes secrets from every file before packaging
a snapshot; host names, addresses, pool and client names stay in it.

## License

This project is licensed under the Apache License 2.0 — see [LICENSE](LICENSE).
