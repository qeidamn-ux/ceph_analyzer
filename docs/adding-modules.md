# Adding Analysis Modules

This guide explains how to add a new analysis module to the framework.

---

## Module Interface

Every module must expose a single function:

```python
def analyze(data: dict) -> dict:
```

**Input**: the full data dictionary returned by `DataLoader.load_all()`.
Keys correspond to JSON files collected by `collect.sh` (e.g.,
`data["osd_df"]` contains the parsed `osd_df.json`).

**Output**:

```python
{
    "name": "MY_MODULE",  # uppercase, used in reports
    "risk": 0,  # integer 0-100
    "messages": [],  # list of str, human-readable findings
    "suggestions": [],  # list of str, remediation steps
    "signals": {},  # optional structured findings consumed by core/facts.py
}
```

### Risk Scale

| Range | Meaning |
|-------|---------|
| 0 | No issues |
| 10-20 | Informational, minor |
| 30-40 | Warning, needs attention |
| 50-70 | Significant problem |
| 80-100 | Critical, immediate action |

---

## Step-by-Step

### 1. Create the module file

Create `modules/my_module.py`:

```python
from modules._common import as_dict, as_list, as_number


def analyze(data):
    result = {
        "name": "MY_MODULE",
        "risk": 0,
        "messages": [],
        "suggestions": [],
    }

    raw = as_dict(data.get("some_key", {}))
    if not raw:
        result["messages"].append("No data available for my_module")
        return result

    # Analysis logic here...
    value = as_number(raw.get("metric"), default=0)
    if value > 90:
        result["risk"] = 60
        result["messages"].append(f"Metric is critically high: {value}")
        result["suggestions"].append("Investigate the root cause")

    return result
```

### 2. Register in analyze.py

Import the module and add a `run_module()` call in the appropriate
section:

```python
from modules import my_module

# In the modules_results list, in the appropriate section:
(run_module("my_module", my_module.analyze, data),)
```

Then add the module name to `MODULE_AREAS` in `core/scoring.py`. Without it the
module becomes an area of its own and its risk is added to the others.

### 3. Write tests

Create `tests/test_my_module.py`:

```python
from modules import my_module
from tests.conftest import data


def test_no_data():
    """Module handles missing data gracefully."""
    d = data()
    result = my_module.analyze(d)
    assert result["risk"] == 0
    assert result["name"] == "MY_MODULE"


def test_healthy():
    """Module reports no risk for normal values."""
    d = data(some_key={"metric": 50})
    result = my_module.analyze(d)
    assert result["risk"] == 0


def test_critical():
    """Module flags critical values."""
    d = data(some_key={"metric": 95})
    result = my_module.analyze(d)
    assert result["risk"] > 0
    assert any("critically high" in m for m in result["messages"])
```

Hand-written dictionaries only prove that the module agrees with itself. When the
module reads a Ceph file, also run it on a real snapshot:

```python
from tests.conftest import snapshot_data


def test_on_real_snapshot():
    assert my_module.analyze(snapshot_data("healthy"))["risk"] == 0
```

### 4. Run tests

```bash
pytest tests/test_my_module.py -v
pytest  # full suite
```

---

## Defensive Parsing Rules

Modules must never crash on unexpected input. Use helpers from
`modules/_common.py`:

| Helper | Purpose |
|--------|---------|
| `as_dict(value)` | Returns `{}` if value is not a dict |
| `as_list(value, wrapper_keys)` | Returns `[]` if value is not a list; optionally unwraps from known dict keys |
| `as_number(value, default)` | Safe numeric conversion, returns default on failure |
| `used_percent(used, available)` | Calculates utilization percentage safely |
| `mean(values)` | Arithmetic mean, returns 0 for empty lists |
| `median(values)` | Median value, returns 0 for empty lists |
| `device_classes(value)` | Extracts device class mapping |
| `osd_latencies`, `pg_states`, `stuck_pgs`, `mgr_modules`, `cephfs_filesystems`, ... | Parsers of the real Ceph formats: use them instead of reading the raw JSON again |

**Rules**:
- Never use `data["key"]` — always `data.get("key", {})`.
- Always wrap with `as_dict()` or `as_list()` before iterating.
- Handle both Reef and Squid JSON formats when applicable.
- If essential data is missing, return `risk=0` with an informational
  message, not an exception.

---

## Available Data Keys

The full list of keys available in the `data` dict is defined in
`tests/conftest.py` (`DATA_KEYS`). Key examples:

- `status`, `health_detail` — cluster health
- `osd_dump`, `osd_df`, `osd_tree`, `osd_perf` — OSD data
- `pg_stat`, `pg_dump`, `pg_dump_stuck` — PG data
- `mon_dump`, `quorum_status` — MON data
- `pool_detail`, `pool_autoscale`, `pool_stats` — pool data
- `crush_dump`, `crush_tree`, `crush_rule_dump` — CRUSH data
- `fs_ls`, `fs_status`, `mds_stat`, `fs_dump` — CephFS/MDS
- `mds_damage_by_fs`, `mds_blocked_ops_by_daemon` — per-fs/daemon
- `mds_pods_k8s`, `mon_pods_k8s`, `nodes_k8s`, `events_failedmount_k8s`,
  `events_provisioning_k8s` — Kubernetes
- `manifest` — collection metadata

---

## Connecting to Correlations

If your module detects a condition that should participate in
cross-module diagnosis:

1. Add relevant facts in `core/facts.py` → `build_facts()`.
2. Add a correlation rule in `core/correlator.py` (see
   [architecture.md](architecture.md) for the correlation engine design).
3. Declare data requirements in `DATA_REQUIREMENTS`.
