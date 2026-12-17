"""Fase 2: nuovi comandi P0, manifest temporale e doppio campione OSD.

Dati sintetici: nessun cluster reale, nessuno snapshot storico.
"""

import json

from conftest import app_copy, data, run_python, write_snapshot

from core.loader import DataLoader
from modules import (
    clock,
    cluster_state,
    hardware,
    health,
    orchestrator,
    pool_settings,
)


# ------------------------------------------------------------ CLUSTER STATE
def test_cluster_state_detects_down_osd_and_host_nearfull():
    values = data(
        osd_stat={
            "num_osds": 10,
            "num_up_osds": 9,
            "num_in_osds": 8,
            "full": False,
            "nearfull": False,
        },
        osd_df_tree={
            "nodes": [
                {"id": -1, "name": "default", "type": "root"},
                {"id": -2, "name": "srv1", "type": "host", "kb": 1000, "kb_used": 900},
            ]
        },
    )

    result = cluster_state.analyze(values)

    assert result["risk"] == 60
    joined = " ".join(result["messages"])
    assert "OSD down: 1 su 10" in joined
    assert "OSD out: 2 su 10" in joined
    assert "srv1 (90%)" in joined


def test_cluster_state_missing_data_is_facts_only():
    result = cluster_state.analyze(data())

    assert result["risk"] == 0
    assert any("non disponibili" in m for m in result["messages"])


# ------------------------------------------------------------ POOL SETTINGS
def test_pool_settings_detects_scrub_disabled_and_pg_mismatch():
    values = data(
        pool_settings_by_pool={
            "ccdfs": {
                "pool_name": "ccdfs",
                "size": 3,
                "min_size": 2,
                "pg_num": 64,
                "pgp_num": 32,
                "noscrub": True,
                "nodeep_scrub": False,
                "erasure_code_profile": "",
            }
        }
    )

    result = pool_settings.analyze(values)

    assert result["risk"] == 35
    joined = " ".join(result["messages"])
    assert "pgp_num (32) inferiore a pg_num (64)" in joined
    assert "noscrub attivo" in joined


def test_pool_settings_detects_inconsistency_with_pool_detail():
    values = data(
        pool_detail=[{"pool_name": "ccdfs", "size": 3, "min_size": 2}],
        pool_settings_by_pool={
            "ccdfs": {
                "pool_name": "ccdfs",
                "size": 2,
                "min_size": 1,
            }
        },
    )

    result = pool_settings.analyze(values)

    assert result["risk"] == 25
    assert any("incoerente tra pool_settings e pool_detail" in m for m in result["messages"])


def test_pool_settings_missing_data_is_facts_only():
    result = pool_settings.analyze(data())

    assert result["risk"] == 0
    assert any("non disponibili" in m for m in result["messages"])


# -------------------------------------------------------------------- CLOCK
def test_clock_uses_quorum_status_names_and_detects_inconsistency():
    values = data(
        mon_dump={
            "mons": [{"rank": 0}, {"rank": 1}, {"rank": 2}],
            "quorum": [0, 1, 2],
        },
        quorum_status={
            "quorum": [0, 1],
            "monmap": {
                "epoch": 7,
                "mons": [
                    {"name": "mon.a", "rank": 0},
                    {"name": "mon.b", "rank": 1},
                    {"name": "mon.c", "rank": 2},
                ],
            },
        },
    )

    result = clock.analyze(values)

    assert result["risk"] == 20
    joined = " ".join(result["messages"])
    assert "mon.a, mon.b" in joined
    assert "epoch 7" in joined
    assert "incoerente tra mon_dump.json e quorum_status.json" in joined


# -------------------------------------------------------------- ORCHESTRATOR
def test_orchestrator_uses_mgr_stat_without_standby():
    values = data(
        mgr_modules={"enabled_modules": ["dashboard"]},
        mgr_stat={"active": "mgr.x", "available": True, "num_standby": 0},
    )

    result = orchestrator.analyze(values)

    assert result["risk"] == 15
    joined = " ".join(result["messages"])
    assert "mgr stat: attivo mgr.x, standby 0" in joined
    assert "Nessun MGR standby" in joined


# ------------------------------------------------------------------ HARDWARE
def _perf(high_ids, latency=200):
    infos = [{"id": i, "perf_stats": {"commit_latency_ms": 1, "apply_latency_ms": 1}} for i in range(5)]
    for osd_id in high_ids:
        infos[osd_id]["perf_stats"] = {
            "commit_latency_ms": latency,
            "apply_latency_ms": latency,
        }
    return {"osdstats": {"osd_perf_infos": infos}}


def _hardware_values(second_latency):
    return data(
        osd_perf=_perf([4]),
        osd_perf_sample2=_perf([4], latency=second_latency),
        device_class={"nodes": [{"name": f"osd.{i}", "class": "ssd"} for i in range(5)]},
        manifest={"sample_interval_seconds": 5},
    )


def test_hardware_second_sample_detects_worsening_outlier():
    result = hardware.analyze(_hardware_values(400))

    assert result["risk"] == 50
    joined = " ".join(result["messages"])
    assert "Doppio campione osd_perf (intervallo 5s)" in joined
    assert "Outlier in peggioramento" in joined


def test_hardware_second_sample_flags_transient_spike():
    result = hardware.analyze(_hardware_values(1))

    assert result["risk"] == 35
    joined = " ".join(result["messages"])
    assert "possibile picco transitorio (R3)" in joined
    assert "peggioramento" not in joined


# -------------------------------------------------------------------- HEALTH
def test_health_reports_manifest_transition_without_extra_risk():
    values = data(
        status={"health": {"status": "HEALTH_OK"}},
        manifest={"health_prev": "HEALTH_WARN", "health_now": "HEALTH_OK"},
    )

    result = health.analyze(values)

    assert result["risk"] == 0
    assert any("HEALTH_WARN -> HEALTH_OK (R20)" in m for m in result["messages"])


# ------------------------------------------------------------------- LOADER
def test_loader_exposes_fase2_files(tmp_path):
    values = data(
        osd_stat={"num_osds": 1},
        osd_df_tree={"nodes": []},
        quorum_status={"quorum": [0]},
        mgr_stat={"active": "mgr.x"},
        osd_perf_sample2={"osdstats": {}},
        manifest={"timestamp_utc": "2026-11-27T13:00:00+00:00"},
        pool_settings_by_pool={"ccdfs": {"pool_name": "ccdfs", "size": 3}},
    )
    snapshot = write_snapshot(tmp_path / "snapshot", values)

    loaded = DataLoader(str(snapshot)).load_all()

    for key in values:
        assert key in loaded, key
    assert loaded["osd_stat"]["num_osds"] == 1
    assert loaded["pool_settings_by_pool"]["ccdfs"]["pool_name"] == "ccdfs"


def test_analyze_publishes_fase2_modules_in_json(tmp_path):
    app = app_copy(tmp_path)
    snapshot = write_snapshot(
        tmp_path / "snapshot",
        data(
            osd_stat={"num_osds": 3, "num_up_osds": 2, "num_in_osds": 3},
        ),
    )

    proc = run_python(
        app / "analyze.py",
        app,
        "--data-dir",
        str(snapshot),
        "--json",
        "--no-history",
        tmp_path=tmp_path,
    )

    assert proc.returncode == 0, proc.stderr
    payload = json.loads(proc.stdout)
    assert len(payload["modules"]) == 33
    names = {module["name"] for module in payload["modules"]}
    assert "CLUSTER STATE / OSD STAT" in names
    assert "POOL SETTINGS / SCRUB" in names
    cluster = next(m for m in payload["modules"] if m["name"] == "CLUSTER STATE / OSD STAT")
    assert cluster["risk"] >= 25
