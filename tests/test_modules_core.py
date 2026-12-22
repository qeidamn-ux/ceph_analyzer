import pytest
from conftest import data

from modules import (
    balancer,
    bluestore_slow_ops,
    capacity,
    ceph_log_analysis,
    cephfs,
    cephfs_state,
    clock,
    cluster_state,
    config,
    crash,
    crush,
    csi_cephfs,
    hardware,
    health,
    mds,
    mds_cache_trend,
    mds_damage,
    mds_lock_deadlock,
    mds_pods,
    mds_replay_lag,
    mds_session_anomaly,
    mgr,
    mon,
    mon_scheduling,
    orchestrator,
    osd,
    perf,
    pg,
    pool,
    pool_settings,
    rados,
    recovery,
    version,
)


def test_pg_detects_degraded_and_inconsistent_with_reef_keys():
    values = data(
        pg_stat={
            "pg_summary": {
                "num_pgs": 100,
                "num_pg_by_state": [
                    {"name": "active+clean", "num": 80},
                    {"name": "active+degraded", "num": 15},
                    {"name": "active+clean+inconsistent", "num": 5},
                ],
            }
        }
    )

    result = pg.analyze(values)

    assert result["risk"] == 60
    assert any("degraded" in m for m in result["messages"])
    assert any("inconsistenze" in m for m in result["messages"])
    assert not any("ottimale" in m for m in result["messages"])


def test_pg_state_name_accepts_legacy_count_key():
    values = data(pg_stat={"pg_summary": {"num_pg_by_state": [{"state_name": "active+degraded", "count": 4}]}})

    result = pg.analyze(values)

    assert result["risk"] == 20
    assert any("degraded" in m for m in result["messages"])


def test_pool_size2_with_inconsistent_pg_warns_about_repair():
    values = data(
        pool_detail=[{"pool_name": "ccdfs", "size": 2, "min_size": 1}],
        pg_stat={"pg_summary": {"num_pg_by_state": [{"name": "active+clean+inconsistent", "num": 5}]}},
    )

    result = pool.analyze(values)

    assert result["risk"] >= 45
    assert any("INCONSISTENZA attiva" in m for m in result["messages"])


def test_config_dump_wrapper_is_recognized():
    values = data(config_dump={"config": [{"section": "global", "name": "osd_pool_default_size", "value": "1"}]})

    result = config.analyze(values)

    assert result["risk"] == 10
    assert any("override" in m for m in result["messages"])


def test_health_unknown_status_is_not_reported_as_healthy():
    result = health.analyze(data())

    assert result["risk"] > 0
    assert any("non disponibile" in m for m in result["messages"])
    assert not any("falsi positivi" in m for m in result["messages"])


def test_health_err_without_check_details_is_critical():
    values = data(status={"health": {"status": "HEALTH_ERR", "checks": {}}})

    result = health.analyze(values)

    assert result["risk"] >= 90
    assert any("check non disponibili" in m for m in result["messages"])


def test_health_filters_rook_stray_host():
    values = data(
        status={
            "health": {
                "status": "HEALTH_WARN",
                "checks": {"CEPHADM_STRAY_HOST": {"summary": {"message": "1 stray host"}}},
            }
        },
        mon_pods_k8s={"items": [{"metadata": {"name": "mon-a"}}]},
    )

    result = health.analyze(values)

    assert result["risk"] == 0
    assert any("ignorato ai fini del rischio" in m for m in result["messages"])


def test_health_warn_without_check_details_keeps_risk():
    values = data(status={"health": {"status": "HEALTH_WARN", "checks": {}}})

    result = health.analyze(values)

    assert result["risk"] == 50
    assert any("check non disponibili" in m for m in result["messages"])


@pytest.mark.parametrize(
    "quorum,expected_risk", [([0, 1, 2, 3, 4], 0), ([0, 1, 2, 3], 0), ([0, 1, 2], 25), ([0, 1], 100)]
)
def test_mon_quorum_uses_majority_not_total(quorum, expected_risk):
    values = data(mon_dump={"mons": [{"rank": i} for i in range(5)], "quorum": quorum})

    result = mon.analyze(values)

    assert result["risk"] == expected_risk


def test_mgr_available_false_is_reported():
    values = data(mgr_dump={"active_name": "a", "available": False, "standbys": []})

    result = mgr.analyze(values)

    assert result["risk"] >= 50
    assert any("available=false" in m for m in result["messages"])


def test_version_handles_unknown_and_detects_mixed_versions():
    unknown = version.analyze(data(versions={"overall": {"unknown": 1}}))
    assert unknown["risk"] == 0
    assert "Versione Cluster: unknown" in " ".join(unknown["messages"])

    mixed = version.analyze(
        data(
            versions={
                "overall": {
                    "ceph version 18.2.7 reef": 2,
                    "ceph version 19.2.0 squid": 1,
                }
            }
        )
    )
    assert mixed["risk"] == 30
    assert any("Versioni miste" in m for m in mixed["messages"])


def test_bluestore_alert_without_named_osd_has_actions():
    values = data(
        health_detail={
            "checks": {"BLUESTORE_SLOW_OP_ALERT": {"summary": {"message": "1 OSD(s) experiencing slow operations"}}}
        },
        osd_perf={
            "osdstats": {
                "osd_perf_infos": [
                    {"id": i, "perf_stats": {"commit_latency_ms": 1, "apply_latency_ms": 2}} for i in range(3)
                ]
            }
        },
    )

    result = bluestore_slow_ops.analyze(values)

    assert result["risk"] == 15
    assert result["suggestions"]


def test_bluestore_median_zero_does_not_create_false_outlier():
    values = data(
        health_detail={"checks": {"BLUESTORE_SLOW_OP_ALERT": {"summary": {"message": "osd.1 slow operations"}}}},
        osd_perf={
            "osdstats": {
                "osd_perf_infos": [
                    {"id": 0, "perf_stats": {"commit_latency_ms": 0, "apply_latency_ms": 0}},
                    {"id": 1, "perf_stats": {"commit_latency_ms": 0, "apply_latency_ms": 200}},
                    {"id": 2, "perf_stats": {"commit_latency_ms": 0, "apply_latency_ms": 300}},
                ]
            }
        },
    )

    result = bluestore_slow_ops.analyze(values)

    assert not any("OUTLIER ISOLATO" in m for m in result["messages"])
    assert any("vicino ad altri OSD" in m for m in result["messages"])
    assert result["signals"] == {"alert_osds": ["1"], "outlier_osds": []}


def test_bluestore_signals_expose_named_outlier_osd():
    values = data(
        health_detail={"checks": {"BLUESTORE_SLOW_OP_ALERT": {"summary": {"message": "osd.1 slow"}}}},
        osd_perf={
            "osdstats": {
                "osd_perf_infos": [
                    {"id": 0, "perf_stats": {"commit_latency_ms": 1, "apply_latency_ms": 1}},
                    {"id": 1, "perf_stats": {"commit_latency_ms": 300, "apply_latency_ms": 100}},
                    {"id": 2, "perf_stats": {"commit_latency_ms": 1, "apply_latency_ms": 1}},
                ]
            }
        },
    )

    result = bluestore_slow_ops.analyze(values)

    assert result["signals"] == {"alert_osds": ["1"], "outlier_osds": ["1"]}


def test_perf_with_null_stats_does_not_crash():
    values = data(
        osd_perf={
            "osdstats": {
                "osd_perf_infos": [
                    {"id": 0, "perf_stats": None},
                    "not-a-dict",
                ]
            }
        }
    )

    result = perf.analyze(values)

    assert isinstance(result["risk"], int)


def test_rados_detects_single_full_osd_despite_low_average():
    values = data(
        osd_df={
            "summary": {"total_kb": 1_000_000, "total_kb_used": 300_000},
            "nodes": [
                {"id": 0, "type": "osd", "kb": 1_000_000, "kb_used": 300_000},
                {"id": 1, "type": "osd", "kb": 10_000, "kb_used": 9_600},
            ],
        }
    )

    result = rados.analyze(values)

    assert result["risk"] >= 40
    assert any("full" in m for m in result["messages"])


def test_mon_pending_with_node_name_is_not_a_scheduling_issue():
    values = data(
        mon_pods_k8s={
            "items": [
                {
                    "metadata": {"name": "mon-a"},
                    "spec": {"nodeName": "node-1"},
                    "status": {"phase": "Pending"},
                }
            ]
        }
    )

    result = mon_scheduling.analyze(values)

    assert result["risk"] == 0
    assert any("gia' assegnato" in m for m in result["messages"])


def test_mds_lock_deadlock_formats_structured_reqid():
    values = data(
        mds_blocked_ops_by_daemon={
            "mds-a": {
                "ops": [
                    {
                        "age": 320,
                        "description": "request waiting on lock",
                        "type_data": {"reqid": {"entity": {"type": "client", "num": 60715765}, "tid": 12345}},
                    }
                ]
            }
        }
    )

    result = mds_lock_deadlock.analyze(values)

    joined = " ".join(result["messages"])
    assert "client.60715765:12345" in joined
    assert "5.3 minuti" in joined


def test_mds_missing_stat_is_not_reported_as_no_active_mds():
    result = cephfs.analyze(data(fs_ls=[{"name": "ccdfs"}]))

    assert result["risk"] == 0
    assert any("non disponibili" in m for m in result["messages"])
    assert not any("Nessun MDS attivo" in m for m in result["messages"])


ALL_MODULES = [
    health,
    bluestore_slow_ops,
    cephfs,
    mds,
    mds_damage,
    mds_lock_deadlock,
    mds_replay_lag,
    mds_cache_trend,
    mds_session_anomaly,
    mds_pods,
    csi_cephfs,
    osd,
    pg,
    pool,
    rados,
    perf,
    mon,
    mon_scheduling,
    mgr,
    version,
    config,
    balancer,
    crash,
    capacity,
    crush,
    hardware,
    recovery,
    clock,
    orchestrator,
    ceph_log_analysis,
    cephfs_state,
    cluster_state,
    pool_settings,
]


@pytest.mark.parametrize("module", ALL_MODULES, ids=lambda m: m.__name__)
def test_every_module_survives_empty_data(module):
    if module is mds_cache_trend:
        result = module.analyze(data(), [])
    else:
        result = module.analyze(data())

    assert isinstance(result["risk"], int)
    assert 0 <= result["risk"] <= 100
    assert isinstance(result["name"], str) and result["name"]
    assert isinstance(result["messages"], list)
    assert all(isinstance(item, str) for item in result["messages"])
    assert isinstance(result["suggestions"], list)
    assert all(isinstance(item, str) for item in result["suggestions"])
    if "signals" in result:
        assert isinstance(result["signals"], dict)
