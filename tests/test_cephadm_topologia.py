"""Formati JSON reali di Ceph Squid su cluster cephadm (verifica 17/12/2026).

Casi ricavati dalla topologia a 6+ nodi (MON/MGR su node01-03, OSD su
node01-06, node07 compute senza OSD): i test precedenti usavano campi
sintetici ('host' sugli OSD, 'status' testuale in orch ps) che Ceph non
produce, per cui questi difetti non emergevano.
"""

import os
import subprocess

from conftest import app_copy, data
from test_collector import _fake_bin, _run_collector

from core.facts import build_facts
from modules import capacity, clock, config, crush, hardware, orchestrator, pg

DISKS = {"node01": 3, "node02": 3, "node03": 3, "node04": 1, "node05": 4, "node06": 4}


def _osd_tree():
    nodes = [{"id": -1, "name": "default", "type": "root", "children": []}]
    osd = 0
    for index, (host, count) in enumerate(DISKS.items()):
        children = list(range(osd, osd + count))
        nodes.append({"id": -(3 + index), "name": host, "type": "host", "children": children})
        for child in children:
            nodes.append(
                {"id": child, "name": f"osd.{child}", "type": "osd", "device_class": "ssd", "crush_weight": 0.488}
            )
        osd += count
    return {"nodes": nodes, "stray": []}


def test_crush_conta_gli_host_dai_children():
    result = crush.analyze(data(osd_tree=_osd_tree()))
    text = " ".join(result["messages"])
    assert "OSD distribuiti su 6 host (1-4 per host)" in text
    assert "Peso CRUSH molto diverso" in text  # node04 1 disco vs 4


def test_device_class_dal_campo_device_class():
    perf = {
        "osdstats": {
            "osd_perf_infos": [
                {"id": i, "perf_stats": {"commit_latency_ms": 1, "apply_latency_ms": 1}} for i in range(3)
            ]
        }
    }
    result = hardware.analyze(data(osd_perf=perf, device_class=_osd_tree()))
    assert any("Classe 'ssd'" in m for m in result["messages"])


def test_pg_non_attivi_sono_critici():
    for state in ("down", "incomplete", "unknown", "undersized+degraded+peered", "stale+active+clean"):
        stat = {
            "pg_summary": {
                "num_pg_by_state": [{"name": state, "num": 2}, {"name": "active+clean", "num": 98}],
                "num_pgs": 100,
            }
        }
        result = pg.analyze(data(pg_stat=stat))
        assert result["risk"] >= 60, state
        assert not any("ottimale" in m for m in result["messages"]), state


def test_pg_remapped_durante_aggiunta_nodo_non_ottimale_ma_senza_rischio():
    stat = {
        "pg_summary": {
            "num_pg_by_state": [
                {"name": "active+remapped+backfill_wait", "num": 30},
                {"name": "active+clean", "num": 99},
            ],
            "num_pgs": 129,
        }
    }
    result = pg.analyze(data(pg_stat=stat))
    assert result["risk"] == 0
    assert any("30 PG attivi ma non clean" in m for m in result["messages"])
    assert not any("ottimale" in m for m in result["messages"])


def test_capacity_usa_percent_used_di_ceph():
    # size=3: bytes_used RAW 900, max_avail NETTO 700 -> Ceph: 900/(900+2100)=30%
    df = {
        "pools": [{"name": "vms", "stats": {"stored": 300, "bytes_used": 900, "max_avail": 700, "percent_used": 0.30}}]
    }
    result = capacity.analyze(data(df=df))
    assert any("occupazione 30.0%" in m for m in result["messages"])
    facts = build_facts(data(df=df), [], None)
    assert facts is not None


def test_clock_legge_time_skew_status():
    sync = {
        "time_skew_status": {
            "node01": {"skew": 0.0, "latency": 0.0, "health": "HEALTH_OK"},
            "node02": {"skew": 0.3, "latency": 0.001, "health": "HEALTH_WARN"},
        },
        "timechecks": {"epoch": 12, "round": 4, "round_status": "finished"},
    }
    result = clock.analyze(data(time_sync=sync, mon_dump={"mons": [{"rank": 0}, {"rank": 1}], "quorum": [0, 1]}))
    assert any("CLOCK_SKEW" in m for m in result["messages"])


def test_orch_ps_status_intero_e_host_offline():
    ps = [
        {"daemon_name": "osd.3", "hostname": "node02", "status": -1, "status_desc": "error"},
        {"daemon_name": "crash.node01", "hostname": "node01", "status": 1, "status_desc": "running"},
    ]
    hosts = [{"hostname": "node01", "status": ""}, {"hostname": "node07", "status": "Offline"}]
    result = orchestrator.analyze(data(orch_ps=ps, orch_host_ls=hosts))
    text = " ".join(result["messages"])
    assert "osd.3" in text and "crash.node01" not in text
    assert "node07" in text
    facts = build_facts(data(orch_ps=ps), [], None)
    assert any("osd.3" in d for d in facts["orchestrator"]["stopped_daemons"])


def test_config_cephadm_non_conta_come_override():
    cfg = [
        {"section": "global", "name": "container_image", "value": "x"},
        {"section": "mgr", "name": "mgr/cephadm/container_init", "value": "True"},
        {"section": "global", "name": "public_network", "value": "10.0.0.0/24"},
    ]
    assert config.analyze(data(config_dump=cfg))["risk"] == 0
    cfg.append({"section": "osd", "name": "osd_max_backfills", "value": "8"})
    assert config.analyze(data(config_dump=cfg))["risk"] == 10


def test_file_vuoti_ma_raccolti_sono_disponibili():
    manifest = {"commands": {"crash.json": "ok", "ceph_log.json": "ok", "pg_dump_stuck.json": "ok"}}
    facts = build_facts(data(manifest=manifest, crash=[], ceph_log=[]), [], None)
    assert facts["available"]["crash"] and facts["available"]["ceph_log"]
    assert facts["available"]["pg_dump_stuck"]
    facts = build_facts(data(crash=[], ceph_log=[]), [], None)
    assert not facts["available"]["crash"]


def test_detect_ceph_scarta_ceph_senza_keyring_e_usa_kubectl(tmp_path):
    app = app_copy(tmp_path)
    # 'ceph' presente ma senza keyring admin: fsid fallisce
    _fake_bin(tmp_path, "ceph", "#!/bin/sh\nexit 1\n")
    _fake_bin(
        tmp_path,
        "kubectl",
        "#!/bin/sh\n"
        'case "$*" in\n'
        "  *'get deploy'*) exit 0 ;;\n"
        "  *exec*) case \"$*\" in *'-f json'*) printf '{}' ;; esac; exit 0 ;;\n"
        "esac\nexit 0\n",
    )
    _fake_bin(tmp_path, "scp", "#!/bin/sh\nexit 0\n")
    env = os.environ.copy()
    env["PATH"] = str(tmp_path / "bin") + os.pathsep + "/usr/bin:/bin"
    env["SCP_DEST"] = ""
    proc = _run_collector(app, env)
    log = (app / "collect.log").read_text(encoding="utf-8")
    assert proc.returncode == 0, log
    assert "command not found" not in log
    assert "Comando Ceph:    kubectl exec" in log
    assert "SKIP SCP_DEST vuoto" in log


def test_detect_ceph_fallisce_se_nessun_metodo_risponde(tmp_path):
    app = app_copy(tmp_path)
    _fake_bin(tmp_path, "ceph", "#!/bin/sh\nexit 1\n")
    env = os.environ.copy()
    env["PATH"] = str(tmp_path / "bin") + os.pathsep + "/usr/bin:/bin"
    proc = subprocess.run(
        ["/bin/bash", str(app / "collect.sh")], cwd=str(app), env=env, text=True, capture_output=True, timeout=60
    )
    log = (app / "collect.log").read_text(encoding="utf-8")
    assert proc.returncode == 1
    assert "senza accesso admin" in log
    assert not (app / "data" / "latest_run").is_symlink()
    assert not list((app / "data" / "history").iterdir())


def _leader_sandbox(tmp_path, leader):
    app = app_copy(tmp_path)
    _fake_bin(
        tmp_path,
        "ceph",
        "#!/bin/sh\n"
        'case "$*" in\n'
        f"  *'quorum_status -f json'*) printf '{{\"quorum_leader_name\":\"{leader}\"}}' ;;\n"
        "  *'-f json'*) printf '{}' ;;\n"
        "esac\nexit 0\n",
    )
    _fake_bin(tmp_path, "hostname", "#!/bin/sh\necho node02\n")
    env = os.environ.copy()
    env["PATH"] = str(tmp_path / "bin") + os.pathsep + "/usr/bin:/bin"
    env["SOLO_SE_LEADER"] = "1"
    env["SCP_DEST"] = ""
    return app, env


def test_solo_se_leader_salta_se_non_leader(tmp_path):
    app, env = _leader_sandbox(tmp_path, "node01")
    proc = _run_collector(app, env)
    log = (app / "collect.log").read_text(encoding="utf-8")
    assert proc.returncode == 0, log
    assert "SKIP: SOLO_SE_LEADER=1 e il leader del quorum e' node01" in log
    assert not list((app / "data" / "history").iterdir())


def test_solo_se_leader_raccoglie_sul_leader(tmp_path):
    app, env = _leader_sandbox(tmp_path, "node02")
    proc = _run_collector(app, env)
    log = (app / "collect.log").read_text(encoding="utf-8")
    assert proc.returncode == 0, log
    assert "Leader del quorum: node02" in log
    assert (app / "data" / "latest_run").is_symlink()


def test_collect_conf_letto_e_ambiente_vince(tmp_path):
    app, env = _leader_sandbox(tmp_path, "node02")
    (app / "collect.conf").write_text(
        'SOLO_SE_LEADER="${SOLO_SE_LEADER-0}"\nSCP_DEST="${SCP_DEST-conf:/x}"\n', encoding="utf-8"
    )
    env.pop("SCP_DEST")
    _run_collector(app, env)
    log = (app / "collect.log").read_text(encoding="utf-8")
    assert "Destinazione:    conf:/x" in log
    assert "Leader del quorum: node02" in log  # SOLO_SE_LEADER=1 da ambiente


def test_rotazione_log(tmp_path):
    app, env = _leader_sandbox(tmp_path, "node02")
    (app / "collect.log").write_text("x" * 2000, encoding="utf-8")
    env["LOG_MAX_BYTES"] = "1000"
    _run_collector(app, env)
    assert (app / "collect.log.1").stat().st_size == 2000
    assert "Leader del quorum" in (app / "collect.log").read_text(encoding="utf-8")


def _warn(name, message, detail=None):
    check = {"severity": "HEALTH_WARN", "summary": {"message": message}}
    status = {"health": {"status": "HEALTH_WARN", "checks": {name: check}}}
    hd = {"checks": {name: dict(check, detail=[{"message": m} for m in (detail or [])])}}
    return status, hd


def test_health_norebalance_pianificato_pesa_poco():
    from modules import health

    status, hd = _warn("OSDMAP_FLAGS", "norebalance flag(s) set")
    assert health.analyze(data(status=status, health_detail=hd))["risk"] == 10
    status, hd = _warn("OSDMAP_FLAGS", "noout,pause flag(s) set")
    assert health.analyze(data(status=status, health_detail=hd))["risk"] == 50


def test_health_host_senza_osd_ne_mon_pesa_poco():
    from modules import health

    mon = {"mons": [{"rank": 0, "name": "node01"}], "quorum": [0]}
    status, hd = _warn(
        "CEPHADM_HOST_CHECK_FAILED",
        "1 hosts fail cephadm check",
        ["host node07 (10.0.10.17) failed check: Can't communicate"],
    )
    base = dict(
        osd_tree=_osd_tree(),
        mon_dump=mon,
        status=status,
        health_detail=hd,
        orch_host_ls=[{"hostname": f"node0{i}"} for i in range(1, 8)],
    )
    assert health.analyze(data(**base))["risk"] == 15
    status, hd = _warn(
        "CEPHADM_HOST_CHECK_FAILED",
        "1 hosts fail cephadm check",
        ["host node04 (10.0.10.14) failed check: Can't communicate"],
    )
    base.update(status=status, health_detail=hd)
    assert health.analyze(data(**base))["risk"] == 50


def test_orchestrator_host_compute_offline_non_conta_due_volte():
    ps = [{"daemon_name": "crash.node07", "hostname": "node07", "status": -1, "status_desc": "host is offline"}]
    hosts = [{"hostname": "node07", "status": "Offline"}, {"hostname": "node04", "status": ""}]
    result = orchestrator.analyze(data(orch_ps=ps, orch_host_ls=hosts, osd_tree=_osd_tree()))
    assert result["risk"] == 5
    hosts[1]["status"] = "Offline"
    ps.append({"daemon_name": "osd.9", "hostname": "node04", "status": -1, "status_desc": "host is offline"})
    assert orchestrator.analyze(data(orch_ps=ps, orch_host_ls=hosts, osd_tree=_osd_tree()))["risk"] == 20


def test_regole_non_applicabili_su_cephadm_senza_cephfs():
    from core.correlator import Correlator

    manifest = {"ceph_command": "ceph", "commands": {"fs_ls.json": "ok"}}
    facts = build_facts(data(manifest=manifest, fs_ls=[]), [], None)
    diagnosis = Correlator(facts).diagnose()
    status = {c["id"]: c["status"] for c in diagnosis["correlations"]}
    for rid in ("R8", "R9", "R11", "R12", "R13", "R14", "R15"):
        assert status[rid] == "not_applicable", rid
    assert diagnosis["summary"]["not_applicable"] == 7
    # senza manifest l'ambiente non e' noto: comportamento invariato
    facts = build_facts(data(fs_ls=[]), [], None)
    assert all(c["status"] != "not_applicable" for c in Correlator(facts).diagnose()["correlations"])


def test_config_attesi_da_file(tmp_path, monkeypatch):
    path = tmp_path / "attesi.txt"
    path.write_text("# commento\nosd_memory_target\n", encoding="utf-8")
    monkeypatch.setenv("CEPH_ANALYZER_CONFIG_ATTESI", str(path))
    cfg = [{"section": "osd", "name": "osd_memory_target", "value": "2147483648"}]
    assert config.analyze(data(config_dump=cfg))["risk"] == 0
    monkeypatch.setenv("CEPH_ANALYZER_CONFIG_ATTESI", str(tmp_path / "manca.txt"))
    assert config.analyze(data(config_dump=cfg))["risk"] == 10


def _log(stamp, message, prio="[WRN]"):
    return {"name": "mon.node01", "channel": "cluster", "priority": prio, "stamp": stamp, "message": message}


def test_log_eventi_rientrati_non_pesano():
    from modules import ceph_log_analysis

    # caso del lab 17/12: OSD giu' 45 ore prima, poi cluster sano
    log = [
        _log("2026-12-15T11:00:00.000000+0000", "Health check failed: 5 osds down (OSD_DOWN)"),
        _log("2026-12-15T11:05:00.000000+0000", "Health check failed: 1 slow ops (SLOW_OPS)"),
        _log("2026-12-15T11:30:00.000000+0000", "Cluster is now healthy", "[INF]"),
        _log("2026-12-17T08:00:00.000000+0000", "overall HEALTH_OK", "[INF]"),
    ]
    manifest = {"timestamp_utc": "2026-12-17T08:16:24+00:00"}
    result = ceph_log_analysis.analyze(data(ceph_log=log, manifest=manifest))
    assert result["risk"] == 0
    assert any("gia' rientrate" in m for m in result["messages"])
    facts = build_facts(data(ceph_log=log, manifest=manifest), [], None)
    assert facts["events"]["log_errors"] == []


def test_log_errore_recente_pesa_ancora():
    from modules import ceph_log_analysis

    log = [
        _log("2026-12-17T07:50:00.000000+0000", "Cluster is now healthy", "[INF]"),
        _log("2026-12-17T08:10:00.000000+0000", "Health check failed: 1 osds down (OSD_DOWN)"),
    ]
    manifest = {"timestamp_utc": "2026-12-17T08:16:24+00:00"}
    # 'Health check failed' ripete un check che HEALTH pesa gia': non si somma
    assert ceph_log_analysis.analyze(data(ceph_log=log, manifest=manifest))["risk"] == 0
    log.append(_log("2026-12-17T08:11:00.000000+0000", "osd.3 failed to start"))
    assert ceph_log_analysis.analyze(data(ceph_log=log, manifest=manifest))["risk"] == 20
    # senza 'stamp' (formato vecchio) tutto resta attivo come prima
    assert ceph_log_analysis.analyze(data(ceph_log=["osd.3 failed"]))["risk"] == 20


def test_csi_non_applicabile_senza_cephfs():
    from modules import csi_cephfs

    auth = {"auth_dump": [{"entity": "client.admin", "caps": {"mds": "allow *"}}]}
    result = csi_cephfs.analyze(data(auth=auth, fs_ls=[]))
    assert result["messages"] == ["Nessun CephFS: verifica utenti CSI CephFS non applicabile"]


def test_collector_scarta_output_non_json(tmp_path):
    app = app_copy(tmp_path)
    _fake_bin(
        tmp_path,
        "ceph",
        "#!/bin/sh\n"
        'case "$*" in\n'
        "  *'mon dump -f json'*) printf 'dumped monmap epoch 1\\n' ;;\n"
        "  *'-f json'*) printf '{}' ;;\n"
        "esac\nexit 0\n",
    )
    env = os.environ.copy()
    env["PATH"] = str(tmp_path / "bin") + os.pathsep + "/usr/bin:/bin"
    env["SCP_DEST"] = ""
    _run_collector(app, env)
    latest = app / "data" / "latest_run"
    assert not (latest / "mon_dump.json").exists()
    assert (latest / "status.json").exists()
    import json as _json

    manifest = _json.loads((latest / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["commands"]["mon_dump.json"] == "invalid_json"
