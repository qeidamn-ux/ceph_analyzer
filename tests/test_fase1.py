"""Fase 1 dello studio correlazioni: consumare i file già raccolti.

Ogni test usa dati sintetici nei formati Reef/Squid: nessun cluster reale,
nessuno snapshot storico, nessuna modifica al collector.
"""

import json

from conftest import app_copy, data, run_python, write_snapshot

from core.loader import DataLoader
from modules import (
    capacity,
    ceph_log_analysis,
    cephfs_state,
    clock,
    crush,
    hardware,
    orchestrator,
    recovery,
)


# ---------------------------------------------------------------- CAPACITY
def test_capacity_detects_nearfull_target_overflow_and_recovery():
    values = data(
        df={"pools": [{"name": "ccdfs", "stats": {"bytes_used": 95, "max_avail": 5}}]},
        pool_autoscale={
            "pools": [
                {
                    "name": "ccdfs",
                    "autoscale_mode": "off",
                    "target_size_bytes": 70,
                }
            ]
        },
        pool_stats={
            "pools": [
                {
                    "pool_name": "ccdfs",
                    "recovery_rate": {"read_bps": 1234},
                }
            ]
        },
    )

    result = capacity.analyze(values)

    assert result["risk"] >= 60
    joined = " ".join(result["messages"])
    assert "95.0%" in joined
    assert "QUASI PIENO" in joined
    assert "target di autoscale" in joined
    assert "Recovery in corso con pool nearfull" in joined


def test_capacity_missing_data_is_facts_only():
    result = capacity.analyze(data())

    assert result["risk"] == 0
    assert any("non disponibili" in m for m in result["messages"])


# ------------------------------------------------------------------- CRUSH
def test_crush_detects_unknown_class_and_failure_domain():
    values = data(
        crush_class_ls=["hdd"],
        crush_rule_dump=[
            {"name": "replicated_hdd", "steps": [{"op": "chooseleaf_firstn", "type": "host"}]},
            {"name": "replicated_ssd", "steps": [{"op": "chooseleaf_firstn", "type": "ssd"}]},
        ],
        crush_tree={"nodes": [{"id": -1, "name": "default", "type": "root"}]},
    )

    result = crush.analyze(values)

    assert result["risk"] >= 40
    joined = " ".join(result["messages"])
    assert "Failure domain rilevato: host" in joined
    assert "classe 'ssd' non presente" in joined


def test_crush_detects_host_imbalance():
    nodes = [{"id": -1, "name": "default", "type": "root"}]
    for index, host in enumerate(["h1", "h1", "h1", "h1", "h2"]):
        nodes.append({"id": index, "name": f"osd.{index}", "type": "osd", "host": host})

    result = crush.analyze(data(osd_tree={"nodes": nodes}))

    assert result["risk"] == 20
    assert any("sbilanciata" in m for m in result["messages"])


# ---------------------------------------------------------------- HARDWARE
def _perf_with_slow(ids):
    infos = [{"id": i, "perf_stats": {"commit_latency_ms": 1, "apply_latency_ms": 1}} for i in range(5)]
    for osd_id in ids:
        infos[osd_id]["perf_stats"] = {
            "commit_latency_ms": 100,
            "apply_latency_ms": 100,
        }
    return {"osdstats": {"osd_perf_infos": infos}}


def test_hardware_isolated_outlier_is_r1():
    values = data(
        osd_perf=_perf_with_slow([4]),
        device_class={"nodes": [{"name": f"osd.{i}", "class": "ssd"} for i in range(5)]},
    )

    result = hardware.analyze(values)

    assert result["risk"] == 35
    assert result["signals"]["outlier_osds"] == ["4"]
    joined = " ".join(result["messages"])
    assert "OUTLIER ISOLATO (R1)" in joined
    assert "device info" in " ".join(result["suggestions"])


def test_hardware_shared_slow_disks_are_r2():
    values = data(
        osd_perf=_perf_with_slow([3, 4]),
        device_class={"nodes": [{"name": f"osd.{i}", "class": "ssd"} for i in range(5)]},
        osd_metadata=[{"id": i, "host": "srv-1", "device_model": "MODEL-X"} for i in range(5)],
    )

    result = hardware.analyze(values)

    assert result["risk"] >= 30
    joined = " ".join(result["messages"])
    assert "bottleneck condiviso (R2)" in joined
    assert "non sostituire" in " ".join(result["suggestions"])


def test_hardware_missing_host_metadata_does_not_claim_shared_bottleneck():
    values = data(
        osd_perf=_perf_with_slow([3, 4]),
        device_class={"nodes": [{"name": f"osd.{i}", "class": "ssd"} for i in range(5)]},
    )

    result = hardware.analyze(values)

    assert result["risk"] == 70
    assert "bottleneck condiviso (R2)" not in " ".join(result["messages"])


def test_hardware_shared_host_from_osd_tree_is_r2():
    values = data(
        osd_perf=_perf_with_slow([3, 4]),
        device_class={"nodes": [{"name": f"osd.{i}", "class": "ssd"} for i in range(5)]},
        osd_tree={"nodes": [{"id": -2, "type": "host", "name": "srv-1", "children": [3, 4]}]},
    )

    result = hardware.analyze(values)

    assert result["risk"] == 100
    assert "bottleneck condiviso (R2)" in " ".join(result["messages"])


# ---------------------------------------------------------------- RECOVERY
def test_recovery_correlates_stuck_pg_blocked_ops_and_nearfull():
    values = data(
        pg_dump_stuck={"inactive": [{"pgid": "1.0"}], "unclean": []},
        progress={"progress": [{"message": "recovery: 10/100", "progress": 0.1}]},
        osd_blocked_ops={"ops": [{"id": 7}]},
        osd_df={"nodes": [{"id": 0, "type": "osd", "kb": 1000, "kb_used": 900}]},
    )

    result = recovery.analyze(values)

    assert result["risk"] == 100
    joined = " ".join(result["messages"])
    assert "PG bloccati: 1" in joined
    assert "Recovery/backfill attivo" in joined
    assert "Operazioni bloccate lato OSD: 1" in joined
    assert "R4" in " ".join(result["suggestions"])


def test_recovery_without_evidence_does_not_claim_failure():
    result = recovery.analyze(data())

    assert result["risk"] == 0
    assert any("non disponibili" in m for m in result["messages"])


# -------------------------------------------------------------------- CLOCK
def test_clock_correlates_skew_with_incomplete_quorum():
    values = data(
        time_sync={
            "time_sync": [
                {"mon": "mon.a", "offset": 0.25},
                {"mon": "mon.b", "offset": 0.0},
            ]
        },
        mon_dump={
            "mons": [{"rank": 0}, {"rank": 1}, {"rank": 2}],
            "quorum": [0],
        },
    )

    result = clock.analyze(values)

    assert result["risk"] == 90
    joined = " ".join(result["messages"])
    assert "CLOCK_SKEW" in joined
    assert "Quorum incompleto" in joined
    assert "R7" in joined


def test_clock_without_skew_points_to_kubernetes():
    values = data(
        mon_dump={
            "mons": [{"rank": 0}, {"rank": 1}, {"rank": 2}],
            "quorum": [0],
        },
        mon_pods_k8s={
            "items": [
                {
                    "metadata": {"name": "mon-a"},
                    "status": {"phase": "Pending"},
                }
            ]
        },
    )

    result = clock.analyze(values)

    assert result["risk"] == 50
    assert any("R8/R9" in m for m in result["messages"])


# -------------------------------------------------------------- ORCHESTRATOR
def test_orchestrator_nfs_disabled_and_rook_context():
    values = data(
        mgr_modules={
            "enabled_modules": ["dashboard"],
            "disabled_modules": ["nfs"],
        },
        nfs_cluster_ls=["my-nfs"],
        mon_pods_k8s={"items": [{"metadata": {"name": "mon-a"}}]},
    )

    result = orchestrator.analyze(values)

    assert result["risk"] == 25
    joined = " ".join(result["messages"])
    assert "modulo 'nfs' disattivato" in joined
    assert "R11" in joined


def test_orchestrator_detects_stopped_daemon():
    values = data(
        orch_ps={
            "daemons": [
                {"daemon_name": "mon.a", "status": "error"},
                {"daemon_name": "osd.0", "status": "running"},
            ]
        }
    )

    result = orchestrator.analyze(values)

    assert result["risk"] == 35
    assert any("non in stato running" in m for m in result["messages"])


# ------------------------------------------------------------------ CEPH LOG
def test_ceph_log_redacts_secrets_and_correlates_crash():
    values = data(
        ceph_log=[
            {"message": "mon.a error: auth key = SUPERSECRET123"},
            {"message": "osd.1 OOM killed"},
            {"message": "client failed to connect"},
        ],
        crash=[{"id": "c1"}],
    )

    result = ceph_log_analysis.analyze(values)

    assert result["risk"] >= 50
    joined = " ".join(result["messages"] + result["suggestions"])
    assert "SUPERSECRET123" not in joined
    assert "<redacted>" in joined
    assert "R15" in joined


def test_ceph_log_missing_is_facts_only():
    result = ceph_log_analysis.analyze(data())

    assert result["risk"] == 0
    assert any("non disponibili" in m for m in result["messages"])


# ------------------------------------------------------------- CEPHFS STATE
def test_cephfs_state_no_active_rank_and_standby_shortage():
    values = data(
        fs_status={
            "fsmap": {
                "filesystems": [
                    {
                        "name": "ccdfs",
                        "mdsmap": {
                            "in": [
                                {"rank": 0, "state": "standby"},
                                {"rank": 1, "state": "standby"},
                            ]
                        },
                        "clients": [{"id": 1}],
                    }
                ]
            }
        },
        fs_dump={"filesystems": [{"name": "ccdfs", "standby_count_wanted": 3}]},
    )

    result = cephfs_state.analyze(values)

    assert result["risk"] == 80
    joined = " ".join(result["messages"])
    assert "nessun rank MDS attivo" in joined
    assert "standby 2/3" in joined
    assert "sessioni per-daemon non raccolte" in joined


def test_cephfs_state_detects_laggy_mds():
    result = cephfs_state.analyze(
        data(
            mds_dump={
                "in": [
                    {"rank": 0, "name": "mds.a", "state": "active", "laggy": True},
                ]
            }
        )
    )

    assert result["risk"] == 35
    assert any("MDS laggy" in m for m in result["messages"])


# ------------------------------------------------------------------ LOADER
def test_loader_exposes_all_fase1_files(tmp_path):
    values = data(
        df={"pools": [{"name": "ccdfs", "stats": {"bytes_used": 10, "max_avail": 90}}]},
        pool_autoscale={"pools": []},
        pool_stats={"pools": []},
        osd_blocked_ops={"ops": []},
        pg_dump_stuck={"inactive": []},
        progress={"progress": []},
        time_sync={"time_sync": []},
        mgr_modules={"enabled_modules": []},
        crush_dump={"buckets": []},
        crush_tree={"nodes": []},
        crush_rule_dump=[],
        crush_class_ls=["hdd"],
        device_class={"nodes": []},
        osd_metadata=[],
        device_ls={},
        ec_profiles=[],
        orch_ls={},
        orch_host_ls={},
        orch_ps={},
        nfs_cluster_ls=[],
        mds_dump={"in": []},
    )
    snapshot = write_snapshot(tmp_path / "snapshot", values)

    loaded = DataLoader(str(snapshot)).load_all()

    for key in values:
        assert key in loaded, key
    assert loaded["crush_class_ls"] == ["hdd"]
    assert loaded["df"]["pools"][0]["name"] == "ccdfs"


def test_analyze_publishes_new_modules_in_json(tmp_path):
    app = app_copy(tmp_path)
    snapshot = write_snapshot(
        tmp_path / "snapshot",
        data(
            df={"pools": [{"name": "ccdfs", "stats": {"bytes_used": 95, "max_avail": 5}}]},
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
    names = {module["name"] for module in payload["modules"]}
    for expected in (
        "CAPACITY / AUTOSCALER",
        "CRUSH / TOPOLOGY",
        "HARDWARE / DEVICE CLASS",
        "RECOVERY / BLOCKED OPS",
        "CLOCK / QUORUM",
        "ORCHESTRATOR / MGR MODULES",
        "CEPH LOG / EVENTS",
        "CEPHFS STATE / CLIENTS",
    ):
        assert expected in names
    capacity_module = next(m for m in payload["modules"] if m["name"] == "CAPACITY / AUTOSCALER")
    assert capacity_module["risk"] >= 30
