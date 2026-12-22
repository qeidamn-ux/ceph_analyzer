"""Fase 3: normalizzazione dei fatti e correlazioni R1–R20.

Le regole si provano sui fatti normalizzati; le stesse regole su JSON reali
sono in test_snapshot_reali.py.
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
        "health": {"status": "HEALTH_OK", "checks": []},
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
            "nearfull_osds": [],
            "nearfull_hosts": [],
            "host_by_osd": {"0": "srv1", "1": "srv1"},
            "class_by_osd": {"0": "ssd", "1": "ssd"},
            "model_by_osd": {"0": "M1", "1": "M1"},
            "majority_model": "M1",
        },
        "pg": {"degraded": 0, "inconsistent": 0, "toofull": 0, "recovering": 0, "stuck": {}},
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
        "recovery": {"blocked": 0, "blocking_osds": [], "active": [], "stalled": False},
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
            "skipped_commands": [],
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
            "trim_stalled": [],
            "clients": {"ccdfs": 2},
            "blocked_reqids": [],
            "old_blocked_reqids": [],
            "session_ids": [1, 2],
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
            "mds_crashes": 0,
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
    f["pg"].update({"toofull": 2, "stuck": {"active+remapped+backfill_toofull": 2}})


def _r5(f):
    f["pg"]["inconsistent"] = 3
    f["pool"]["redundancy"]["ccdfs"] = {"size": 2, "min_size": 1}


def _r6(f):
    f["pg"]["degraded"] = 5
    f["osd"]["out"] = 1


def _r7(f):
    f["clock"].update({"max_offset_s": 0.5, "quorum": [0, 1]})


def _r8(f):
    f["mon"].update({"quorum": [0], "pending_without_node": ["rook-ceph-mon-a"]})


def _r9(f):
    f["mon"].update({"quorum": [0], "node_not_ready": ["node-1"]})


def _r10(f):
    f["mgr"].update({"available": False, "skipped_commands": ["osd_perf.json"]})


def _r11(f):
    f["health"]["checks"].append("CEPHADM_STRAY_HOST")
    f["environment"]["is_rook"] = True


def _r12(f):
    f["cephfs"].update(
        {
            "cache_growing": ["mds-a"],
            "trim_stalled": ["mds-a (400 segmenti, soglia 256)"],
        }
    )


def _r13(f):
    f["cephfs"]["old_blocked_reqids"] = ["client.1:99"]


def _r14(f):
    f["environment"]["is_rook"] = True
    f["cephfs"]["auth_cap_missing"] = ["client.csi-cephfs-node"]
    f["events"]["failed_mount"] = ["ns/pod-1: MountVolume.MountDevice failed: mount error 13"]


def _r15(f):
    f["events"].update({"crashes": 2, "mds_crashes": 2})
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
                    {"id": 1, "perf_stats": {"commit_latency_ms": 300, "apply_latency_ms": 300}},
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
                "pool_name": "ccdfs",
                "pg_autoscale_mode": "off",
                "target_bytes": 1000,
                "logical_used": 2000,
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
    assert facts["osd"]["latency_ms"] == {"0": 1, "1": 300}
    assert facts["osd"]["slow_osds"] == ["1"]
    assert facts["osd"]["down"] == 1
    assert facts["pg"]["inconsistent"] == 5
    assert facts["pool"]["autoscale_off"] == ["ccdfs"]
    assert facts["pool"]["target_exceeded"] == ["ccdfs"]
    assert facts["environment"]["health_prev"] == "HEALTH_OK"
    assert facts["environment"]["health_now"] == "HEALTH_WARN"
    assert facts["modules"]["messages"] == {}


def test_facts_use_history_and_module_signals_as_evidence():
    modules = [
        {
            "name": "MDS CACHE TREND",
            "messages": ["messaggio testuale senza struttura"],
            "signals": {"cache_growing": ["mds-a"]},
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

    values = data(manifest={"health_prev": "HEALTH_OK", "health_now": "HEALTH_WARN"}, osd_perf=perf(80))
    history = [
        {"occupancy_pct": {"ccdfs": 40.0}, "nearfull_osds": [], "osd_perf": perf(2)},
        {"occupancy_pct": {"ccdfs": 60.0}, "nearfull_osds": [], "osd_perf": perf(10)},
    ]

    facts = build_facts(values, modules, history)

    assert facts["cephfs"]["cache_growing"] == ["mds-a"]
    assert len(facts["capacity"]["history"]) == 2
    assert facts["available"]["history"] is True
    assert facts["osd"]["latency_jump"] is True  # 80 ms ora contro 10 ms nell'ultimo storico


def test_facts_ignore_module_message_text_for_signals():
    values = data(
        osd_perf={
            "osdstats": {
                "osd_perf_infos": [
                    {"id": 0, "perf_stats": {"commit_latency_ms": 1, "apply_latency_ms": 1}},
                ]
            }
        },
        mds_perf_dump_by_daemon={
            "mds-a": {"mds_log": {"evadd": 100, "evtrm": 20, "seg": 300}},
        },
    )
    messages_only = [
        {
            "name": "BLUESTORE SLOW OPS",
            "messages": ["OUTLIER ISOLATO osd.0", "osd.0 indicato nell'alert"],
        },
        {
            "name": "HARDWARE / DEVICE CLASS",
            "messages": ["osd.0 OUTLIER"],
        },
        {
            "name": "MDS CACHE TREND",
            "messages": ["[mds-a] cache items in crescita monotona su 3 raccolte"],
        },
        {
            "name": "MDS REPLAY LAG",
            "messages": ["nessun trim osservato"],
        },
    ]
    facts = build_facts(values, messages_only)

    assert facts["osd"]["slow_osds"] == []
    assert facts["osd"]["outlier_osds"] == []
    assert facts["cephfs"]["cache_growing"] == []
    assert facts["cephfs"]["trim_stalled"]  # derivato da mds_log.seg, non dal testo


def test_facts_use_structured_module_signals():
    values = data(
        osd_perf={
            "osdstats": {
                "osd_perf_infos": [
                    {"id": 0, "perf_stats": {"commit_latency_ms": 1, "apply_latency_ms": 1}},
                    {"id": 1, "perf_stats": {"commit_latency_ms": 200, "apply_latency_ms": 100}},
                ]
            }
        },
        mds_perf_dump_by_daemon={
            "mds-a": {"mds_log": {"evadd": 100, "evtrm": 20, "seg": 30}},
        },
    )
    modules = [
        {
            "name": "BLUESTORE SLOW OPS",
            "signals": {"alert_osds": ["1"], "outlier_osds": ["1"]},
        },
        {
            "name": "HARDWARE / DEVICE CLASS",
            "signals": {"outlier_osds": ["1"]},
        },
        {
            "name": "MDS CACHE TREND",
            "signals": {"cache_growing": ["mds-b"]},
        },
    ]
    facts = build_facts(values, modules)

    assert facts["osd"]["slow_osds"] == ["1"]
    assert facts["osd"]["outlier_osds"] == ["1"]
    assert facts["cephfs"]["cache_growing"] == ["mds-b"]
    assert facts["cephfs"]["trim_stalled"] == []


def test_trim_uses_ceph_mds_trim_threshold_not_the_event_ratio():
    def stalled(seg, config=()):
        dump = {"mds-a": {"mds_log": {"evadd": 100, "evtrm": 0, "seg": seg}}}
        return build_facts(data(mds_perf_dump_by_daemon=dump, config_dump=list(config)))["cephfs"]["trim_stalled"]

    # Un MDS appena partito non ha ancora rimosso nulla: e' normale.
    assert stalled(20) == []
    assert stalled(256) == []
    assert len(stalled(257)) == 1
    assert stalled(257, [{"name": "mds_log_max_segments", "value": "256"}]) == []


def test_facts_quorum_requires_explicit_nonempty_quorum_and_detects_mismatch():
    empty_status = build_facts(
        data(
            mon_dump={"mons": [{"rank": 0}, {"rank": 1}], "quorum": [0, 1]},
            quorum_status={"quorum": [], "monmap": {"mons": [{"rank": 0}, {"rank": 1}]}},
        )
    )
    assert empty_status["clock"]["quorum"] == []
    assert empty_status["clock"]["quorum_ok"] is False
    assert empty_status["clock"]["quorum_mismatch"] is True

    status_empty_dump_missing = build_facts(
        data(
            mon_dump={"mons": [{"rank": 0}, {"rank": 1}, {"rank": 2}]},
            quorum_status={"quorum": [], "monmap": {"mons": [{"rank": 0}, {"rank": 1}, {"rank": 2}]}},
        )
    )
    assert status_empty_dump_missing["clock"]["quorum_ok"] is False
    assert status_empty_dump_missing["clock"]["quorum_mismatch"] is False

    only_dump = build_facts(data(mon_dump={"mons": [{"rank": 0}], "quorum": [0]}, quorum_status={}))
    assert only_dump["clock"]["quorum"] == [0]
    assert only_dump["clock"]["quorum_ok"] is True
    assert only_dump["clock"]["quorum_mismatch"] is False


def test_quorum_status_empty_is_reported_as_quorum_problem():
    facts = build_facts(
        data(
            time_sync={"time_skew_status": {"mon.a": {"offset": 0.5}}},
            mon_dump={"mons": [{"rank": 0}, {"rank": 1}], "quorum": [0, 1]},
            quorum_status={"quorum": [], "monmap": {"mons": [{"rank": 0}, {"rank": 1}]}},
        )
    )
    assert facts["clock"]["quorum_ok"] is False
    entry = _entry(Correlator(facts).diagnose(), "R7")
    assert entry["status"] == "matched", entry
    assert any("incoerente" in item for item in entry["evidence"])


def test_latency_jump_ignores_zero_baseline_in_second_sample_and_history():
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

    second_zero = build_facts(data(osd_perf=perf(0), osd_perf_sample2=perf(100)))
    assert second_zero["osd"]["latency_jump"] is False

    history_zero = [
        {"occupancy_pct": {}, "nearfull_osds": [], "osd_perf": perf(0)},
        {"occupancy_pct": {}, "nearfull_osds": [], "osd_perf": perf(100)},
    ]
    assert build_facts(data(osd_perf=perf(0)), [], history_zero)["osd"]["latency_jump"] is False

    history_positive = [{"occupancy_pct": {}, "nearfull_osds": [], "osd_perf": perf(10)}]
    assert build_facts(data(osd_perf=perf(80)), [], history_positive)["osd"]["latency_jump"] is True
    # Il triplo di un valore minimo resta un valore minimo.
    assert build_facts(data(osd_perf=perf(40)), [], history_positive)["osd"]["latency_jump"] is False
    # Un salto gia' presente nello storico non riguarda lo snapshot corrente.
    old_jump = [{"osd_perf": perf(2)}, {"osd_perf": perf(90)}]
    assert build_facts(data(osd_perf=perf(90)), [], old_jump)["osd"]["latency_jump"] is False


def test_every_rule_has_a_documented_runbook():
    from pathlib import Path

    runbooks_doc = (Path(__file__).resolve().parents[1] / "docs" / "runbooks.md").read_text(encoding="utf-8")
    runbook_ids = [rule.runbook for rule in RULES]
    assert len(set(runbook_ids)) == len(RULES)
    for runbook_id in runbook_ids:
        assert f"## {runbook_id} " in runbooks_doc, runbook_id


def test_correlator_rule_exception_is_explicit_error():
    from core.correlator import Rule

    bad_rule = Rule(
        "R99",
        "Regola difettosa",
        "high",
        0.8,
        [],
        lambda facts: 1 / 0,
        "azione mai usata",
        "RB-99",
    )
    diagnosis = Correlator(_base_facts(), rules=[bad_rule]).diagnose()
    entry = _entry(diagnosis, "R99")

    assert entry["status"] == "error"
    assert entry["error"] == "division by zero"
    assert entry["evidence"] == []
    assert entry["missing"] == []
    assert entry["recommended_action"] == ""
    assert diagnosis["errors"] == ["R99"]
    assert diagnosis["summary"]["errors"] == 1


def test_report_prints_rule_error_without_fake_evidence(capsys):
    from core.correlator import Rule
    from core.report import ReportBuilder

    bad_rule = Rule(
        "R99",
        "Regola difettosa",
        "high",
        0.8,
        [],
        lambda facts: 1 / 0,
        "azione mai usata",
        "RB-99",
    )
    diagnosis = Correlator(_base_facts(), rules=[bad_rule]).diagnose()
    ReportBuilder([], 0, diagnosis).print_console()
    output = capsys.readouterr().out

    assert "errori: 1" in output
    assert "[R99]" in output and "error" in output
    assert "Errore: division by zero" in output
    assert "Evidenza:" not in output


def test_cli_exits_3_on_correlator_rule_error(tmp_path, monkeypatch, capsys):
    import analyze
    from core import correlator

    app = app_copy(tmp_path)
    snapshot = tmp_path / "snapshot"
    write_snapshot(snapshot, data())

    bad_rule = correlator.Rule(
        "R99",
        "Regola difettosa",
        "high",
        0.8,
        [],
        lambda facts: 1 / 0,
        "azione mai usata",
        "RB-99",
    )
    monkeypatch.chdir(app)
    monkeypatch.setattr(correlator, "RULES", list(correlator.RULES) + [bad_rule])

    exit_code = analyze.main(["--data-dir", str(snapshot), "--no-history", "--json"])

    assert exit_code == 3
    payload = json.loads(capsys.readouterr().out)
    assert payload["diagnosis"]["errors"] == ["R99"]
    assert payload["diagnosis"]["summary"]["errors"] == 1


def _two_slow_osds():
    return {
        "osdstats": {
            "osd_perf_infos": [
                {"id": 0, "perf_stats": {"commit_latency_ms": 200, "apply_latency_ms": 0}},
                {"id": 1, "perf_stats": {"commit_latency_ms": 300, "apply_latency_ms": 0}},
            ]
        }
    }


def test_r2_does_not_infer_shared_bottleneck_without_host_metadata():
    facts = build_facts(data(osd_perf=_two_slow_osds()))

    assert facts["osd"]["slow_osds"] == ["0", "1"]
    assert facts["osd"]["shared_bottleneck"] is False
    assert _entry(Correlator(facts).diagnose(), "R2")["status"] == "not_matched"


def test_r2_requires_known_shared_host():
    same_host = {"nodes": [{"id": -2, "type": "host", "name": "srv-1", "children": [0, 1]}]}
    facts = build_facts(data(osd_perf=_two_slow_osds(), osd_tree=same_host))

    assert facts["osd"]["shared_bottleneck"] is True
    entry = _entry(Correlator(facts).diagnose(), "R2")
    assert entry["status"] == "matched", entry
    assert any("srv-1" in item for item in entry["evidence"])


def test_r2_does_not_match_same_device_class_on_different_hosts():
    values = data(
        osd_perf=_two_slow_osds(),
        device_class={"nodes": [{"name": "osd.0", "class": "ssd"}, {"name": "osd.1", "class": "ssd"}]},
        osd_tree={
            "nodes": [
                {"id": -2, "type": "host", "name": "srv-1", "children": [0]},
                {"id": -3, "type": "host", "name": "srv-2", "children": [1]},
            ]
        },
    )
    facts = build_facts(values)

    assert facts["osd"]["shared_bottleneck"] is False
    assert _entry(Correlator(facts).diagnose(), "R2")["status"] == "not_matched"


def test_r2_does_not_match_with_partial_host_metadata():
    facts = build_facts(data(osd_perf=_two_slow_osds(), osd_metadata=[{"id": 0, "host": "srv-1"}]))

    assert facts["osd"]["shared_bottleneck"] is False
    assert _entry(Correlator(facts).diagnose(), "R2")["status"] == "not_matched"


ROOK = {"ceph_command": "kubectl exec -n rook-ceph deploy/rook-ceph-tools -- ceph"}


def _k8s_event(reason, message, name="pod-1"):
    return {"reason": reason, "message": message, "involvedObject": {"namespace": "app", "name": name}}


def _r14_facts(caps, events, manifest=ROOK):
    commands = {"auth.json": "ok", "events_failedmount_k8s.json": "ok", "events_provisioning_k8s.json": "ok"}
    return build_facts(
        data(
            fs_ls=[{"name": "cephfs"}],
            auth={"auth_dump": [{"entity": "client.csi-cephfs-node", "caps": caps}]},
            events_failedmount_k8s={"items": events},
            events_provisioning_k8s={"items": []},
            manifest=dict(manifest, commands=dict(commands, **{"fs_ls.json": "ok"})),
        )
    )


def test_r14_matches_on_failed_cephfs_mount_and_missing_mds_cap():
    event = _k8s_event(
        "FailedMount", "MountVolume.MountDevice failed: driver rook-ceph.cephfs.csi.ceph.com mount error 13"
    )
    entry = _entry(Correlator(_r14_facts({"mon": "allow r"}, [event])).diagnose(), "R14")
    assert entry["status"] == "matched", entry
    assert any("app/pod-1" in item for item in entry["evidence"])

    # Con le cap presenti il mount fallisce per un altro motivo.
    facts = _r14_facts({"mon": "allow r", "mds": "allow *"}, [event])
    assert _entry(Correlator(facts).diagnose(), "R14")["status"] == "not_matched"
    # Un volume RBD o un Secret mancante non riguardano CephFS.
    other = _k8s_event("FailedMount", 'MountVolume.SetUp failed: secret "x" not found')
    facts = _r14_facts({"mon": "allow r"}, [other])
    assert _entry(Correlator(facts).diagnose(), "R14")["status"] == "not_matched"


def test_r14_is_not_applicable_outside_kubernetes():
    facts = _r14_facts({"mon": "allow r"}, [], manifest={"ceph_command": "ceph"})
    assert _entry(Correlator(facts).diagnose(), "R14")["status"] == "not_applicable"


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
