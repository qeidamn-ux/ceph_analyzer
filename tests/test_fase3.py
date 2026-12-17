"""Fase 3: normalizzazione dei fatti e correlazioni R1–R20.

I test usano solo dizionari sintetici: nessun cluster reale, nessuna
raccolta e nessuno snapshot storico del repository.
"""

import copy
import json

import pytest
from conftest import app_copy, data, run_python, write_snapshot

from core.correlator import DATA_REQUIREMENTS, RULES, Correlator
from core.facts import build_facts


def _base_facts():
    """Fatti completi ma con tutte le condizioni negative."""
    available = {key: True for key in DATA_REQUIREMENTS["R1"]}
    for keys in DATA_REQUIREMENTS.values():
        available.update({key: True for key in keys})
    available.update(
        {
            "status": True,
            "health_detail": True,
            "osd_perf": True,
            "osd_perf_sample2": True,
            "ceph_log": True,
            "pg_stat": True,
        }
    )
    return {
        "available": available,
        "environment": {
            "framework_version": "8.9",
            "ceph_cmd": "ceph",
            "is_rook": False,
            "timestamp_utc": "2026-11-30T10:00:00+00:00",
            "health_prev": "HEALTH_OK",
            "health_now": "HEALTH_OK",
            "sample_interval_seconds": 0,
        },
        "health": {"status": "HEALTH_OK", "checks": [], "stray_host": False},
        "osd": {
            "latency_ms": {"0": 2.0, "1": 3.0},
            "latency_second_ms": {"0": 2.0, "1": 3.0},
            "median_ms": 2.5,
            "slow_osds": [],
            "outlier_osds": [],
            "worsening_outliers": [],
            "improving_outliers": [],
            "latency_jump": False,
            "shared_bottleneck": False,
            "down": 0,
            "out": 0,
            "nearfull": False,
            "nearfull_osds": [],
            "nearfull_hosts": [],
            "host_by_osd": {"0": "srv1", "1": "srv1"},
            "class_by_osd": {"0": "ssd", "1": "ssd"},
            "model_by_osd": {"0": "M1", "1": "M1"},
            "majority_model": "M1",
        },
        "pg": {"degraded": 0, "inconsistent": 0, "stuck": {}},
        "pool": {
            "redundancy": {"ccdfs": {"size": 3, "min_size": 2}},
            "occupancy_pct": {"ccdfs": 30.0},
            "nearfull_pools": [],
            "autoscale_off": [],
            "target_exceeded": [],
            "scrub_disabled": [],
            "pgp_mismatch": [],
            "recovery_pools": [],
        },
        "recovery": {"blocked": 0, "active": [], "stalled": False},
        "clock": {
            "max_offset_s": 0.01,
            "quorum_ok": True,
            "quorum": [0, 1, 2],
            "total_mons": 3,
            "quorum_mismatch": False,
        },
        "mon": {
            "quorum": [0, 1, 2],
            "total": 3,
            "pending_without_node": [],
            "node_not_ready": [],
        },
        "mgr": {
            "available": True,
            "active": "mgr.x",
            "standby": 1,
            "enabled_modules": ["dashboard"],
            "disabled_modules": [],
        },
        "orchestrator": {
            "is_rook": False,
            "ceph_cmd": "ceph",
            "stopped_daemons": [],
            "nfs_clusters": [],
            "cephadm_data": True,
        },
        "cephfs": {
            "cache_growing": [],
            "cache_started_at": {},
            "trim_stalled": False,
            "blocked_reqids": [],
            "old_blocked_reqids": [],
            "session_ids": [1, 2],
            "csi_sessions_missing": False,
            "auth_cap_missing": [],
            "mds_restarts": [],
        },
        "events": {
            "log_lines": 0,
            "log_errors": [],
            "log_restarts": [],
            "pvc_pending": [],
            "failed_mount": [],
            "crashes": 0,
        },
        "capacity": {"history": [], "nearfull_pools": [], "recovery_pools": []},
        "modules": {"risk": {}, "messages": {}},
    }


# Ogni funzione riceve una copia dei fatti negativi e deve far scattare SOLO
# la regola sotto test (le altre non vengono verificate, ma la fixture resta
# volutamente minima per evitare sovrapposizioni).
def _r1(f):
    f["health"]["checks"].append("BLUESTORE_SLOW_OP_ALERT")
    f["osd"].update(
        {
            "slow_osds": ["1"],
            "outlier_osds": ["1"],
            "latency_ms": {"0": 2.0, "1": 400.0},
        }
    )


def _r2(f):
    f["osd"].update(
        {
            "slow_osds": ["0", "1"],
            "shared_bottleneck": True,
            "host_by_osd": {"0": "srv1", "1": "srv1"},
            "class_by_osd": {"0": "ssd", "1": "ssd"},
        }
    )


def _r3(f):
    f["health"]["checks"].append("BLUESTORE_SLOW_OP_ALERT")
    f["osd"]["improving_outliers"] = ["1"]
    f["events"]["log_errors"] = ["timeout on osd.1"]


def _r4(f):
    f["recovery"].update({"blocked": 2, "stalled": True})
    f["pg"]["stuck"] = {"unfound": 1}
    f["osd"]["nearfull_osds"] = ["osd.1 (91%)"]


def _r5(f):
    f["pg"]["inconsistent"] = 3
    f["pool"]["redundancy"]["ccdfs"] = {"size": 2, "min_size": 1}


def _r6(f):
    f["pg"]["degraded"] = 5
    f["osd"]["out"] = 1


def _r7(f):
    f["clock"].update({"max_offset_s": 0.5, "quorum_ok": False, "quorum_mismatch": True})


def _r8(f):
    f["mon"].update({"quorum": [0], "pending_without_node": ["rook-ceph-mon-a"]})


def _r9(f):
    f["mon"].update({"quorum": [0], "node_not_ready": ["node-1"]})


def _r10(f):
    f["mgr"].update({"available": False, "disabled_modules": ["nfs", "orch"]})


def _r11(f):
    f["health"]["checks"].append("CEPHADM_STRAY_HOST")
    f["environment"]["is_rook"] = True


def _r12(f):
    f["cephfs"].update(
        {
            "cache_growing": ["mds-a"],
            "cache_started_at": {"rook-ceph-mds-mds-a-abc": "2026-11-30T08:00:00Z"},
            "trim_stalled": True,
        }
    )


def _r13(f):
    f["cephfs"]["old_blocked_reqids"] = ["client.1:99"]


def _r14(f):
    f["cephfs"].update(
        {
            "csi_sessions_missing": True,
            "auth_cap_missing": ["client.csi-cephfs"],
        }
    )
    f["events"].update(
        {
            "pvc_pending": ["ns/data Pending"],
            "failed_mount": ["FailedMount for ns/data"],
        }
    )


def _r15(f):
    f["events"]["crashes"] = 2
    f["cephfs"]["mds_restarts"] = ["rook-ceph-mds-a: OOMKilled"]


def _r16(f):
    f["capacity"]["history"] = [
        {"occupancy_pct": {"ccdfs": 50.0}, "nearfull_osds": [], "latency_ms": {}, "health": ""},
        {"occupancy_pct": {"ccdfs": 70.0}, "nearfull_osds": ["osd.0 (88%)"], "latency_ms": {}, "health": ""},
    ]
    f["osd"]["nearfull_osds"] = ["osd.0 (88%)", "osd.1 (91%)"]


def _r17(f):
    f["pool"].update(
        {
            "autoscale_off": ["ccdfs"],
            "target_exceeded": ["ccdfs"],
            "occupancy_pct": {"ccdfs": 92.0},
        }
    )


def _r18(f):
    f["orchestrator"]["stopped_daemons"] = ["mds.a (stopped)"]
    f["events"]["log_errors"] = ["mds.a failed to start"]


def _r19(f):
    f["orchestrator"]["nfs_clusters"] = ["nfs"]
    f["mgr"]["disabled_modules"] = ["nfs"]


def _r20(f):
    f["environment"].update(
        {
            "health_prev": "HEALTH_OK",
            "health_now": "HEALTH_WARN",
            "sample_interval_seconds": 5,
        }
    )
    f["osd"].update(
        {
            "latency_jump": True,
            "latency_second_ms": {"0": 200.0, "1": 300.0},
        }
    )


POSITIVES = {
    "R1": _r1,
    "R2": _r2,
    "R3": _r3,
    "R4": _r4,
    "R5": _r5,
    "R6": _r6,
    "R7": _r7,
    "R8": _r8,
    "R9": _r9,
    "R10": _r10,
    "R11": _r11,
    "R12": _r12,
    "R13": _r13,
    "R14": _r14,
    "R15": _r15,
    "R16": _r16,
    "R17": _r17,
    "R18": _r18,
    "R19": _r19,
    "R20": _r20,
}


def _entry(diagnosis, rule_id):
    return next(item for item in diagnosis["correlations"] if item["id"] == rule_id)


# ------------------------------------------------------------------- REGOLE
@pytest.mark.parametrize("rule_id,mutate", POSITIVES.items(), ids=POSITIVES.keys())
def test_each_rule_has_positive_and_negative_fixture(rule_id, mutate):
    negative = Correlator(_base_facts()).diagnose()
    assert _entry(negative, rule_id)["status"] == "not_matched", negative

    facts = copy.deepcopy(_base_facts())
    mutate(facts)
    positive = Correlator(facts).diagnose()
    entry = _entry(positive, rule_id)

    assert entry["status"] == "matched", entry
    assert entry["evidence"], entry
    assert entry["confidence"] > 0
    assert entry["severity"] in ("info", "low", "medium", "high", "critical")
    assert entry["recommended_action"], entry
    assert entry["runbook"].startswith("RB-")


def test_correlator_evaluates_all_twenty_rules():
    diagnosis = Correlator(_base_facts()).diagnose()

    assert diagnosis["rules_evaluated"] == 20
    assert len(RULES) == 20
    assert set(POSITIVES) == {rule.id for rule in RULES}
    assert diagnosis["framework_version"] == "8.9"
    assert diagnosis["engine"] == "core.correlator"


def test_every_required_file_is_reported_in_facts_availability():
    """Nessuna regola può restare per sempre 'insufficient_data' per una
    dimenticanza nella mappa 'available' costruita da build_facts()."""
    available = build_facts({})["available"]

    for rule_id, keys in DATA_REQUIREMENTS.items():
        for key in keys:
            assert key in available, f"{rule_id}: '{key}' non esiste in facts.available"


def test_missing_data_is_insufficient_not_a_false_negative():
    diagnosis = Correlator(build_facts(data())).diagnose()

    assert diagnosis["matched"] == []
    assert diagnosis["insufficient_data"] == [rule.id for rule in RULES]
    assert all(_entry(diagnosis, rule.id)["evidence"] == [] for rule in RULES)
    assert all(_entry(diagnosis, rule.id)["missing"] for rule in RULES)


# -------------------------------------------------------------------- FACTS
def test_facts_normalize_synthetic_reef_squid_data():
    values = data(
        status={"health": {"status": "HEALTH_WARN"}},
        health_detail={"checks": {"BLUESTORE_SLOW_OP_ALERT": {"summary": {"message": "osd.1 slow"}}}},
        osd_perf={
            "osdstats": {
                "osd_perf_infos": [
                    {"id": 0, "perf_stats": {"commit_latency_ms": 1, "apply_latency_ms": 1}},
                    {"id": 1, "perf_stats": {"commit_latency_ms": 300, "apply_latency_ms": 100}},
                ]
            }
        },
        osd_stat={"num_osds": 3, "num_up_osds": 2, "num_in_osds": 3},
        pg_stat={"pg_summary": {"num_pg_by_state": [{"name": "active+clean+inconsistent", "num": 5}]}},
        df={
            "pools": [
                {
                    "name": "ccdfs",
                    "stats": {
                        "bytes_used": 2000,
                        "max_avail": 8000,
                    },
                }
            ]
        },
        pool_autoscale=[
            {
                "name": "ccdfs",
                "autoscale_mode": "off",
                "target_size_bytes": 1000,
            }
        ],
        manifest={
            "health_prev": "HEALTH_OK",
            "health_now": "HEALTH_WARN",
            "sample_interval_seconds": 5,
        },
    )

    facts = build_facts(values)

    assert facts["health"]["status"] == "HEALTH_WARN"
    assert facts["health"]["checks"] == ["BLUESTORE_SLOW_OP_ALERT"]
    assert facts["osd"]["latency_ms"] == {"0": 2.0, "1": 400.0}
    assert facts["osd"]["slow_osds"] == ["1"]
    assert facts["osd"]["down"] == 1
    assert facts["pg"]["inconsistent"] == 5
    assert facts["pool"]["autoscale_off"] == ["ccdfs"]
    assert facts["pool"]["target_exceeded"] == ["ccdfs"]
    assert facts["environment"]["health_prev"] == "HEALTH_OK"
    assert facts["environment"]["health_now"] == "HEALTH_WARN"
    assert facts["modules"]["messages"] == {}


def test_facts_use_history_and_module_messages_as_evidence():
    values = data(
        manifest={"health_prev": "HEALTH_OK", "health_now": "HEALTH_WARN"},
        osd_perf={
            "osdstats": {
                "osd_perf_infos": [
                    {"id": 0, "perf_stats": {"commit_latency_ms": 1, "apply_latency_ms": 1}},
                ]
            }
        },
    )
    modules = [
        {
            "name": "MDS CACHE TREND",
            "messages": ["[mds-a] cache items in crescita monotona su 3 raccolte"],
        }
    ]

    def perf(latency):
        return {
            "osdstats": {
                "osd_perf_infos": [
                    {
                        "id": 0,
                        "perf_stats": {"commit_latency_ms": latency, "apply_latency_ms": 0},
                    }
                ]
            }
        }

    history = [
        {"occupancy_pct": {"ccdfs": 40.0}, "nearfull_osds": [], "osd_perf": perf(2)},
        {"occupancy_pct": {"ccdfs": 60.0}, "nearfull_osds": [], "osd_perf": perf(10)},
    ]

    facts = build_facts(values, modules, history)

    assert facts["cephfs"]["cache_growing"] == ["mds-a"]
    assert len(facts["capacity"]["history"]) == 2
    assert facts["available"]["history"] is True
    assert facts["osd"]["latency_jump"] is True  # 10ms contro 2ms nello storico


# ---------------------------------------------------------------------- CLI
def _diagnosis_snapshot(tmp_path):
    snapshot = tmp_path / "snapshot"
    write_snapshot(
        snapshot,
        data(
            status={"health": {"status": "HEALTH_WARN"}},
            manifest={
                "health_prev": "HEALTH_OK",
                "health_now": "HEALTH_WARN",
                "sample_interval_seconds": 5,
            },
            osd_perf={
                "osdstats": {
                    "osd_perf_infos": [
                        {"id": 0, "perf_stats": {"commit_latency_ms": 1, "apply_latency_ms": 1}},
                    ]
                }
            },
            osd_perf_sample2={
                "osdstats": {
                    "osd_perf_infos": [
                        {"id": 0, "perf_stats": {"commit_latency_ms": 200, "apply_latency_ms": 200}},
                    ]
                }
            },
        ),
    )
    return snapshot


def test_cli_json_exposes_diagnosis_and_writes_requested_file(tmp_path):
    app = app_copy(tmp_path)
    snapshot = _diagnosis_snapshot(tmp_path)
    output = tmp_path / "diagnosis.json"

    proc = run_python(
        app / "analyze.py",
        app,
        "--data-dir",
        str(snapshot),
        "--json",
        "--no-history",
        "--diagnosis-json",
        str(output),
        tmp_path=tmp_path,
    )

    assert proc.returncode == 0, proc.stderr
    payload = json.loads(proc.stdout)
    assert payload["diagnosis"]["rules_evaluated"] == 20
    assert _entry(payload["diagnosis"], "R20")["status"] == "matched"
    written = json.loads(output.read_text(encoding="utf-8"))
    assert written == payload["diagnosis"]


def test_cli_console_prints_correlation_section(tmp_path):
    app = app_copy(tmp_path)
    snapshot = _diagnosis_snapshot(tmp_path)

    proc = run_python(
        app / "analyze.py",
        app,
        "--data-dir",
        str(snapshot),
        "--no-history",
        tmp_path=tmp_path,
    )

    assert proc.returncode == 0, proc.stderr
    assert "CORRELAZIONI (Fase 3" in proc.stdout
    assert "[R20]" in proc.stdout
    assert "Azione consigliata:" in proc.stdout


def test_cli_invalid_diagnosis_directory_is_usage_error(tmp_path):
    app = app_copy(tmp_path)

    proc = run_python(
        app / "analyze.py",
        app,
        "--diagnosis-json",
        str(tmp_path / "missing" / "diagnosis.json"),
        tmp_path=tmp_path,
    )

    assert proc.returncode == 2
    assert "--diagnosis-json" in proc.stderr
