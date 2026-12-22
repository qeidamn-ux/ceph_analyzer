"""Normalizzazione dei fatti per il motore di correlazione (Fase 3).

Questo modulo NON emette diagnosi e NON suggerisce azioni: trasforma i raw
JSON raccolti (e, quando disponibili, i segnali strutturati dei moduli già
eseguiti) in un dizionario stabile con chiavi esplicite. Le regole in
``correlator.py`` lavorano solo su questo dizionario.

Tutti i parser sono difensivi: un file vuoto, troncato o in un formato
leggermente diverso tra Reef e Squid non deve far cadere l'intero report.
"""

import re

from modules._common import (
    as_dict,
    as_list,
    as_number,
    autoscale_settings,
    blocking_osds,
    cephfs_filesystems,
    is_rook,
    latency_limits,
    log_errors,
    log_restarts,
    mds_trim_backlog,
    median,
    mgr_modules,
    nearfull_osds,
    new_crashes,
    osd_classes,
    osd_host_map,
    osd_latencies,
    osd_models,
    pg_states,
    pool_scrub_flags,
    recovering_pools,
    split_log_lines,
    stuck_pgs,
    used_percent,
)

CLIENT_RE = re.compile(r"client\.(\d+)")

NEARFULL = 85
# Un outlier deve superare anche la soglia di attenzione della sua classe:
# 6 ms contro una mediana di 1 ms non e' un disco guasto.
OUTLIER_RATIO = 5

# chiave dei fatti -> file del collector (per leggere l'esito nel manifest)
COLLECTED_FILES = {
    "ceph_log": "ceph_log.json",
    "crash": "crash.json",
    "pg_dump_stuck": "pg_dump_stuck.json",
    "osd_blocked_ops": "osd_blocked_ops.json",
    "nfs_cluster_ls": "nfs_cluster_ls.json",
    "progress": "progress.json",
    "pool_autoscale": "pool_autoscale.json",
    "events_failedmount_k8s": "events_failedmount_k8s.json",
    "events_provisioning_k8s": "events_provisioning_k8s.json",
}


def _osd_ids(values):
    result = set()
    for value in as_list(values):
        if isinstance(value, bool):
            continue
        if isinstance(value, int) and value >= 0:
            result.add(str(value))
        elif isinstance(value, str) and value.strip().isdigit():
            result.add(value.strip())
    return sorted(result, key=int)


def _osd_sort_key(value):
    text = str(value)
    return (0, int(text)) if text.isdigit() else (1, text)


def _is_latency_jump(old, recent, device_class=None):
    # Anche qui serve la soglia assoluta: da 1 a 4 ms non e' un salto.
    old = as_number(old)
    recent = as_number(recent)
    return old > 0 and recent > old * 3 and recent > latency_limits(device_class)[0]


def _checks(data):
    names = set()
    for source in (data.get("health_detail"), data.get("status")):
        health = as_dict(source)
        raw = health.get("checks", {})
        if isinstance(raw, dict):
            names.update(str(key) for key in raw)
        elif isinstance(raw, list):
            for entry in raw:
                name = entry.get("type", entry.get("name")) if isinstance(entry, dict) else entry
                if name:
                    names.add(str(name))
    return sorted(names)


def _nearfull_hosts(osd_df_tree):
    nodes = as_list(as_dict(osd_df_tree).get("nodes"), ("nodes",))
    result = []
    for node in nodes:
        if not isinstance(node, dict) or str(node.get("type", "")).lower() != "host":
            continue
        total = as_number(node.get("kb"))
        if total <= 0:
            continue
        used = as_number(node.get("kb_used"))
        pct = used_percent(used, total - used)
        if pct >= NEARFULL:
            result.append(f"{node.get('name', 'host?')} ({pct:.0f}%)")
    return result


def _pg(data):
    states = pg_states(data)

    def count(*words):
        return sum(num for name, num in states.items() if any(word in name for word in words))

    return {
        "degraded": count("degraded"),
        "inconsistent": count("inconsistent"),
        # backfill_toofull / recovery_toofull: e' Ceph stesso a dire che la
        # ricostruzione e' ferma per mancanza di spazio.
        "toofull": count("toofull"),
        "recovering": count("recovering", "backfilling"),
        "stuck": stuck_pgs(data.get("pg_dump_stuck")),
    }


def _pool_name(entry):
    value = entry.get("pool_name", entry.get("name")) if isinstance(entry, dict) else None
    return str(value) if value else "N/A"


def _occupation(pool):
    stats = as_dict(pool.get("stats")) if isinstance(pool, dict) else {}
    # 'percent_used' e' il valore calcolato da Ceph (colonna %USED di
    # 'ceph df'): bytes_used / (bytes_used + spazio RAW disponibile).
    # Va preferito: 'bytes_used' e' RAW (x3 con size=3) mentre 'max_avail'
    # e' gia' NETTO (diviso per la replica), quindi bytes_used/(bytes_used +
    # max_avail) sovrastimava l'occupazione (30% reale -> ~56%, nearfull
    # all'80% gia' con ~57% reale).
    raw = stats.get("percent_used")
    if raw is not None:
        value = as_number(raw)
        return value if value > 1 else value * 100
    stored = stats.get("stored")
    available = stats.get("max_avail")
    if stored is not None and available is not None:
        # entrambi netti: confronto omogeneo
        return used_percent(stored, available)
    # Ultimo fallback (snapshot sintetici/vecchi senza percent_used e stored).
    used = stats.get("bytes_used", stats.get("bytes_used_bytes"))
    if used is not None and available is not None:
        return used_percent(used, available)
    return None


def _pool_facts(data):
    pools = as_list(as_dict(data.get("df")).get("pools"), ("pools",))
    if not pools:
        pools = [
            p for p in as_list(data.get("pool_detail")) if isinstance(p, dict) and isinstance(p.get("stats"), dict)
        ]

    occupancy = {}
    for pool in pools:
        if not isinstance(pool, dict):
            continue
        pct = _occupation(pool)
        if pct is not None:
            occupancy[_pool_name(pool)] = pct

    redundancy = {}
    for pool in as_list(data.get("pool_detail")):
        if isinstance(pool, dict) and (pool.get("size") is not None or pool.get("min_size") is not None):
            redundancy[_pool_name(pool)] = {
                "size": int(as_number(pool.get("size"))),
                "min_size": int(as_number(pool.get("min_size"))),
            }

    autoscale = autoscale_settings(data.get("pool_autoscale"))
    autoscale_off = [name for name, cfg in autoscale.items() if cfg["mode"] == "off" and cfg["target"]]
    target_exceeded = [name for name, cfg in autoscale.items() if cfg["target"] and cfg["used"] > cfg["target"] * 1.2]

    pgp_targets = {
        _pool_name(pool): as_number(pool.get("pg_placement_num_target"))
        for pool in as_list(data.get("pool_detail"))
        if isinstance(pool, dict)
    }
    scrub_disabled = []
    pgp_mismatch = []
    for name, payload in sorted(as_dict(data.get("pool_settings_by_pool")).items()):
        cfg = payload if isinstance(payload, dict) else {}
        if pool_scrub_flags(cfg):
            scrub_disabled.append(name)
        pg_num = int(as_number(cfg.get("pg_num")))
        pgp_num = int(as_number(cfg.get("pgp_num")))
        if pg_num and pgp_num and pgp_num < pg_num and pgp_targets.get(name, 0) < pg_num:
            pgp_mismatch.append(name)

    return {
        "redundancy": redundancy,
        "occupancy_pct": occupancy,
        "nearfull_pools": [name for name, pct in occupancy.items() if pct >= NEARFULL],
        "autoscale_off": autoscale_off,
        "target_exceeded": target_exceeded,
        "scrub_disabled": scrub_disabled,
        "pgp_mismatch": pgp_mismatch,
        "recovery_pools": recovering_pools(data.get("pool_stats")),
    }


def _recovery(data, pg):
    blocking = blocking_osds(data.get("osd_blocked_ops"))

    # L'evento 'Global Recovery Event' di progress resta aperto anche quando
    # la recovery e' ferma: 'attiva' significa che qualcosa si muove davvero
    # (PG in recovering/backfilling o pool con velocita' > 0).
    active = []
    if pg["recovering"]:
        active.append(f"{pg['recovering']} PG in recovery/backfill")
    pools = recovering_pools(data.get("pool_stats"))
    if pools:
        active.append("pool: " + ", ".join(pools))

    return {
        "blocked": len(blocking),
        "blocking_osds": [f"osd.{osd_id}" for osd_id, _ in blocking],
        "active": active,
        "stalled": bool((pg["stuck"] or blocking or pg["toofull"]) and not active),
    }


def _offsets(data):
    raw = data.get("time_sync")
    entries = []
    if isinstance(raw, dict):
        entries = as_list(raw.get("time_sync"), ("time_sync", "mons", "entries", "stats"))
        skew_map = raw.get("time_skew_status")  # formato reale time-sync-status
        if not entries and isinstance(skew_map, dict):
            entries = [dict(v, mon=k) for k, v in skew_map.items() if isinstance(v, dict)]
        if not entries:
            entries = [
                {"mon": name, "offset": value}
                for name, value in raw.items()
                if isinstance(value, (int, float)) and not isinstance(value, bool)
            ]
    else:
        entries = as_list(raw)
    result = []
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        for key in ("offset", "clock_offset", "skew", "delta"):
            if key in entry:
                result.append(abs(as_number(entry[key])))
                break
    return result


def _quorum(data):
    dump = as_dict(data.get("mon_dump"))
    mons = [m for m in as_list(dump.get("mons"), ("mons",)) if isinstance(m, dict)]
    dump_has_quorum = isinstance(dump.get("quorum"), list)
    dump_quorum = (
        {q for q in as_list(dump.get("quorum")) if isinstance(q, int) and not isinstance(q, bool)}
        if dump_has_quorum
        else set()
    )

    status = as_dict(data.get("quorum_status"))
    monmap = as_dict(status.get("monmap"))
    status_mons = [m for m in as_list(monmap.get("mons"), ("mons",)) if isinstance(m, dict)]
    status_has_quorum = isinstance(status.get("quorum"), list)
    status_quorum = (
        {q for q in as_list(status.get("quorum")) if isinstance(q, int) and not isinstance(q, bool)}
        if status_has_quorum
        else set()
    )
    if status_has_quorum:
        quorum = status_quorum
        if status_mons:
            mons = status_mons
    else:
        quorum = dump_quorum

    total = len(mons)
    required = total // 2 + 1 if total else 0
    return {
        "quorum": sorted(quorum),
        "total": total,
        "quorum_ok": bool(required) and len(quorum) >= required,
        "mismatch": bool(dump_has_quorum and status_has_quorum and dump_quorum != status_quorum),
    }


def _mon(data):
    pending = []
    for pod in as_list(as_dict(data.get("mon_pods_k8s")).get("items"), ("items",)):
        if not isinstance(pod, dict):
            continue
        status = as_dict(pod.get("status"))
        spec = as_dict(pod.get("spec"))
        if status.get("phase") == "Pending" and not spec.get("nodeName"):
            metadata = as_dict(pod.get("metadata"))
            pending.append(str(metadata.get("name", "mon?")))

    not_ready = []
    for node in as_list(as_dict(data.get("nodes_k8s")).get("items"), ("items",)):
        if not isinstance(node, dict):
            continue
        status = as_dict(node.get("status"))
        conditions = as_list(status.get("conditions"), ("conditions",))
        ready = any(isinstance(c, dict) and c.get("type") == "Ready" and c.get("status") == "True" for c in conditions)
        if conditions and not ready:
            metadata = as_dict(node.get("metadata"))
            not_ready.append(str(metadata.get("name", "node?")))

    quorum = _quorum(data)
    return {
        "quorum": quorum["quorum"],
        "total": quorum["total"],
        "pending_without_node": pending,
        "node_not_ready": not_ready,
    }


def _mgr(data):
    enabled, disabled = mgr_modules(data.get("mgr_modules"))
    mgr = as_dict(data.get("mgr_dump"))
    stat = as_dict(data.get("mgr_stat"))
    available = stat.get("available", mgr.get("available", None))
    standby = int(
        as_number(stat.get("num_standby", stat.get("standbys", len(as_list(mgr.get("standbys"), ("standbys",))))))
    )
    manifest = as_dict(data.get("manifest"))
    if manifest.get("mgr_responding") is False:
        available = False
    commands = as_dict(manifest.get("commands"))
    return {
        "available": available,
        "skipped_commands": sorted(name for name, outcome in commands.items() if outcome == "skipped_no_mgr"),
        "active": stat.get("active", stat.get("active_name", mgr.get("active_name", "?"))),
        "standby": standby,
        "enabled_modules": sorted(enabled),
        "disabled_modules": sorted(disabled),
    }


def _orchestrator(data, manifest):
    ceph_cmd = str(manifest.get("ceph_command", "")) if isinstance(manifest, dict) else ""
    stopped = []
    daemon_entries = as_list(as_dict(data.get("orch_ps")).get("daemons"), ("daemons", "items", "ps"))
    if not daemon_entries:
        daemon_entries = as_list(data.get("orch_ps"))
    for entry in daemon_entries:
        if not isinstance(entry, dict):
            continue
        status = entry.get("status", entry.get("state", ""))
        if isinstance(status, int) and not isinstance(status, bool):
            # cephadm: intero (-1 error, 0 stopped, 1 running) + 'status_desc'
            status = {-1: "error", 0: "stopped"}.get(status, "running")
        status = str(status).lower()
        if any(word in status for word in ("stopped", "failed", "inactive", "down", "error")):
            name = entry.get("daemon_name", entry.get("name", entry.get("id", "?")))
            stopped.append(f"{name} ({status})")

    raw_nfs = data.get("nfs_cluster_ls")
    if isinstance(raw_nfs, dict):
        raw_nfs = as_list(raw_nfs.get("clusters"), ("clusters", "items"))
    clusters = {str(x) for x in as_list(raw_nfs) if isinstance(x, (str, int))}
    # Con il modulo 'nfs' spento 'nfs cluster ls' fallisce: il servizio si
    # riconosce dagli altri dati che lascia (servizi orch, pool .nfs).
    for service in as_list(data.get("orch_ls")):
        if isinstance(service, dict) and service.get("service_type") == "nfs":
            clusters.add(str(service.get("service_name", "nfs")))
    if any(_pool_name(pool) == ".nfs" for pool in as_list(data.get("pool_detail"))):
        clusters.add("pool .nfs")

    return {
        "is_rook": is_rook(data),
        "ceph_cmd": ceph_cmd,
        "stopped_daemons": stopped,
        "nfs_clusters": sorted(clusters),
        "cephadm_data": bool(data.get("orch_ls") or data.get("orch_host_ls") or stopped),
    }


def _k8s_events(raw, *words):
    """Messaggi degli eventi Kubernetes che contengono una delle parole."""
    result = []
    for event in as_list(as_dict(raw).get("items")):
        if not isinstance(event, dict):
            continue
        target = as_dict(event.get("involvedObject"))
        message = str(event.get("message", ""))
        if any(word in message.lower() for word in words):
            result.append(f"{target.get('namespace', '?')}/{target.get('name', '?')}: {message}"[:200])
    return result


def _events(data):
    # come il modulo CEPH LOG: solo eventi recenti e non rientrati
    lines, _resolved = split_log_lines(data)
    crashes = new_crashes(data.get("crash"))
    return {
        "log_lines": len(lines),
        "log_errors": log_errors(lines),
        "log_restarts": log_restarts(lines),
        # FailedMount e ProvisioningFailed sono eventi Kubernetes: nel log di
        # Ceph non compaiono mai. Il driver CSI RBD e' escluso.
        "failed_mount": _k8s_events(data.get("events_failedmount_k8s"), "cephfs", "mount error"),
        "pvc_pending": _k8s_events(data.get("events_provisioning_k8s"), "cephfs"),
        "crashes": len(crashes),
        "mds_crashes": sum(1 for crash in crashes if str(crash.get("entity_name", "")).startswith("mds.")),
    }


def _fmt_reqid(reqid):
    if isinstance(reqid, str):
        return reqid
    if isinstance(reqid, dict):
        entity = as_dict(reqid.get("entity"))
        return f"{entity.get('type', '?')}.{entity.get('num', '?')}:{reqid.get('tid', '?')}"
    return str(reqid)


def _client_ids(reqid):
    if isinstance(reqid, str):
        return [int(x) for x in CLIENT_RE.findall(reqid)]
    if isinstance(reqid, dict):
        entity = as_dict(reqid.get("entity"))
        num = entity.get("num")
        if entity.get("type") == "client" and isinstance(num, int) and not isinstance(num, bool):
            return [num]
    return []


def _cephfs(data, events, module_signals):
    blocked = []
    old_blocked = []
    for _daemon, dump in sorted(as_dict(data.get("mds_blocked_ops_by_daemon")).items(), key=lambda item: str(item[0])):
        for op in as_list(as_dict(dump).get("ops"), ("ops",)):
            if not isinstance(op, dict):
                continue
            reqid = _fmt_reqid(as_dict(op.get("type_data")).get("reqid", "?"))
            blocked.append(reqid)
            if as_number(op.get("age")) >= 300:
                old_blocked.append(reqid)

    sessions = []
    for entries in as_dict(data.get("mds_session_ls_by_daemon")).values():
        for session in as_list(entries):
            if isinstance(session, dict) and session.get("id") is not None:
                sessions.append(session["id"])

    auth_missing = []
    auth = data.get("auth")
    entries = as_list(as_dict(auth).get("auth_dump"), ("auth_dump",)) if isinstance(auth, dict) else as_list(auth)
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        entity = str(entry.get("entity", ""))
        if not any(marker in entity for marker in ("k8s", "csi", "client.admin")):
            continue
        if any(marker in entity for marker in ("csi-rbd", "rbd-node", "rbd-provisioner", "admin")):
            continue
        caps = as_dict(entry.get("caps"))
        cap = caps.get("mds", "")
        text = " ".join(cap) if isinstance(cap, list) else str(cap)
        if "allow" not in text:
            auth_missing.append(entity)

    known = [fs["clients"] for fs in cephfs_filesystems(data) if fs["clients"] is not None]

    trend_signals = as_dict(module_signals.get("MDS CACHE TREND"))
    growing = sorted(
        {value for value in as_list(trend_signals.get("cache_growing")) if isinstance(value, str) and value}
    )

    mds_restarts = [line for line in events["log_restarts"] if "mds." in line.lower()]
    for pod in as_list(as_dict(data.get("mds_pods_k8s")).get("items"), ("items",)):
        metadata = as_dict(pod.get("metadata")) if isinstance(pod, dict) else {}
        name = str(metadata.get("name", ""))
        if name and "mds" in name.lower():
            for container in as_list(as_dict(pod.get("status")).get("containerStatuses"), ("containerStatuses",)):
                # Dopo il riavvio il motivo sta in lastState; in state c'e' il
                # processo nuovo, gia' running.
                for key in ("state", "lastState"):
                    reason = as_dict(as_dict(as_dict(container).get(key)).get("terminated")).get("reason")
                    if reason in ("OOMKilled", "Error"):
                        mds_restarts.append(f"{name}: {reason}")

    return {
        "cache_growing": growing,
        "trim_stalled": sorted(mds_trim_backlog(data)),
        "blocked_reqids": blocked,
        "old_blocked_reqids": old_blocked,
        "session_ids": sessions,
        "clients_known": bool(known),
        "clients": sum(known),
        "auth_cap_missing": auth_missing,
        "mds_restarts": mds_restarts,
    }


def _rook_known(orchestrator):
    """True se si sa con certezza se il cluster e' Rook o no.

    Rook e' riconosciuto dai pod o dal comando kubectl; 'non Rook' e' certo
    solo se il collector ha usato un comando non-kubectl o ci sono dati cephadm.
    """
    if orchestrator["is_rook"]:
        return True
    return bool(orchestrator["ceph_cmd"]) or bool(orchestrator["cephadm_data"])


def _has_cephfs(data, commands):
    """True/False se si sa se esiste CephFS; None se i dati non bastano."""
    if as_list(data.get("fs_ls")):
        return True
    for key in ("mds_stat", "fs_dump"):
        raw = as_dict(data.get(key))
        fsmap = as_dict(raw.get("fsmap")) or raw
        if as_list(fsmap.get("filesystems")):
            return True
    if any(as_dict(data.get(k)) for k in ("mds_perf_dump_by_daemon", "mds_session_ls_by_daemon")):
        return True
    if commands.get("fs_ls.json") == "ok":
        return False
    return None


def _has_orch(data, commands):
    """True/False se si sa se cephadm gestisce i demoni; None se non si sa.

    'orch ps' fallisce sia senza orchestratore sia con il MGR giu': il
    secondo caso non dimostra nulla.
    """
    if data.get("orch_ps") or data.get("orch_ls") or commands.get("orch_ps.json") == "ok":
        return True
    mgr_ok = as_dict(data.get("mgr_stat")).get("available") is True
    if mgr_ok and commands.get("orch_ps.json") == "warn":
        return False
    return None


def _history_context(history):
    result = []
    for snap in as_list(history):
        if not isinstance(snap, dict):
            continue
        pools = as_list(as_dict(snap.get("df")).get("pools"), ("pools",))
        occupancy = {}
        for pool in pools:
            if isinstance(pool, dict):
                pct = _occupation(pool)
                if pct is not None:
                    occupancy[_pool_name(pool)] = pct
        result.append(
            {
                "timestamp": snap.get("timestamp"),
                "occupancy_pct": occupancy,
                "nearfull_osds": nearfull_osds(snap.get("osd_df"), NEARFULL),
                "latency_ms": osd_latencies(snap.get("osd_perf")),
                "health": str(as_dict(as_dict(snap.get("status")).get("health")).get("status", "")),
            }
        )
    return result


def _module_index(module_results):
    index = {}
    for module in as_list(module_results):
        if not isinstance(module, dict):
            continue
        name = str(module.get("name", "")).upper()
        index[name] = {
            "risk": module.get("risk", 0),
            "messages": [str(m) for m in as_list(module.get("messages"))],
            "suggestions": [str(s) for s in as_list(module.get("suggestions"))],
            "signals": as_dict(module.get("signals")),
        }
    return index


def build_facts(data, module_results=None, history=None):
    """Costruisce il dizionario dei fatti normalizzati.

    data: snapshot corrente caricato da DataLoader.
    module_results: risultati già calcolati dai 33 moduli (opzionale).
    history: lista di snapshot storici ridotti, da load_history_context().
    """
    data = as_dict(data)
    modules = _module_index(module_results)
    messages = {name: value["messages"] for name, value in modules.items()}
    signals = {name: value["signals"] for name, value in modules.items()}
    manifest = as_dict(data.get("manifest"))

    latency = osd_latencies(data.get("osd_perf"))
    second = osd_latencies(data.get("osd_perf_sample2"))
    median_ms = median(list(latency.values()))
    classes = osd_classes(data)
    slow = sorted(oid for oid, value in latency.items() if value > latency_limits(classes.get(oid))[1])
    bluestore_signals = as_dict(signals.get("BLUESTORE SLOW OPS"))
    slow.extend(_osd_ids(bluestore_signals.get("alert_osds")))
    slow = sorted(set(slow), key=_osd_sort_key)

    outliers = set(_osd_ids(bluestore_signals.get("outlier_osds")))
    outliers.update(_osd_ids(as_dict(signals.get("HARDWARE / DEVICE CLASS")).get("outlier_osds")))
    if not outliers and median_ms > 0:
        outliers = {
            oid
            for oid, value in latency.items()
            if value > median_ms * OUTLIER_RATIO and value > latency_limits(classes.get(oid))[0]
        }
    worsening = sorted(oid for oid, value in second.items() if oid in latency and value > latency[oid])
    improving = sorted(
        oid for oid, value in second.items() if oid in latency and outliers and oid in outliers and value < latency[oid]
    )

    hosts = osd_host_map(data)
    models = osd_models(data)
    model_counts = {}
    for model in models.values():
        model_counts[str(model)] = model_counts.get(str(model), 0) + 1
    majority_model = max(model_counts, key=model_counts.get) if model_counts else None

    shared = False
    if len(slow) > 1 and all(hosts.get(oid) for oid in slow):
        shared = len({hosts[oid] for oid in slow}) == 1

    clock = _quorum(data)
    events = _events(data)
    pool = _pool_facts(data)
    pg = _pg(data)
    orchestrator = _orchestrator(data, manifest)
    cephfs = _cephfs(data, events, signals)

    stat = as_dict(data.get("osd_stat"))
    # Con due campioni si confrontano quelli; altrimenti lo snapshot corrente
    # con l'ultimo dello storico (lo storico non contiene quello corrente).
    history_points = _history_context(history)
    if second:
        before, after = latency, second
    else:
        before, after = (history_points[-1]["latency_ms"] if history_points else {}), latency
    latency_jump = any(_is_latency_jump(before.get(oid), value, classes.get(oid)) for oid, value in after.items())

    available = {
        key: bool(data.get(key))
        for key in (
            "status",
            "health_detail",
            "osd_perf",
            "osd_perf_sample2",
            "time_sync",
            "ceph_log",
            "pool_detail",
            "df",
            "osd_df",
            "osd_stat",
            "osd_df_tree",
            "pg_dump_stuck",
            "osd_blocked_ops",
            "progress",
            "mon_dump",
            "mgr_dump",
            "mgr_modules",
            "orch_ps",
            "nfs_cluster_ls",
            "events_failedmount_k8s",
            "events_provisioning_k8s",
            "mon_pods_k8s",
            "pool_autoscale",
            "nodes_k8s",
            "mds_cache_status_by_daemon",
            "mds_perf_dump_by_daemon",
            "mds_blocked_ops_by_daemon",
            "mds_session_ls_by_daemon",
            "auth",
            "manifest",
            "crash",
            "pg_stat",
        )
    }
    available["history"] = bool(history)
    available["mons"] = bool(clock["total"])
    # Un file raccolto con successo ma vuoto ('[]': nessun crash, nessun
    # blocked-by, nessun cluster NFS, pg dump_stuck vuoto su cluster sano) e'
    # un dato valido, non un dato mancante. Prima queste regole restavano
    # sempre 'insufficient_data' proprio sui cluster sani.
    commands = as_dict(manifest.get("commands"))
    for key, filename in COLLECTED_FILES.items():
        if not available.get(key) and commands.get(filename) == "ok":
            available[key] = True

    return {
        "available": available,
        "environment": {
            "framework_version": "8.9",
            "ceph_cmd": orchestrator["ceph_cmd"],
            "is_rook": orchestrator["is_rook"],
            "rook_known": _rook_known(orchestrator),
            "has_cephfs": _has_cephfs(data, commands),
            "has_orch": _has_orch(data, commands),
            "timestamp_utc": manifest.get("timestamp_utc"),
            "health_prev": manifest.get("health_prev"),
            "health_now": manifest.get("health_now", as_dict(as_dict(data.get("status")).get("health")).get("status")),
            "sample_interval_seconds": as_number(manifest.get("sample_interval_seconds")),
        },
        "health": {
            "status": str(as_dict(as_dict(data.get("status")).get("health")).get("status", "UNKNOWN")),
            "checks": _checks(data),
            "stray_host": "CEPHADM_STRAY_HOST" in _checks(data),
        },
        "osd": {
            "latency_ms": latency,
            "latency_second_ms": second,
            "median_ms": median_ms,
            "slow_osds": slow,
            "outlier_osds": sorted(outliers, key=_osd_sort_key),
            "worsening_outliers": worsening,
            "improving_outliers": improving,
            "latency_jump": latency_jump,
            "shared_bottleneck": shared,
            "down": max(int(as_number(stat.get("num_osds"))) - int(as_number(stat.get("num_up_osds"))), 0)
            if stat
            else 0,
            "out": max(int(as_number(stat.get("num_osds"))) - int(as_number(stat.get("num_in_osds"))), 0)
            if stat
            else 0,
            "nearfull_osds": nearfull_osds(data.get("osd_df"), NEARFULL),
            "nearfull_hosts": _nearfull_hosts(data.get("osd_df_tree")),
            "host_by_osd": {k: v for k, v in hosts.items() if v},
            "class_by_osd": {k: v for k, v in classes.items() if v},
            "model_by_osd": models,
            "majority_model": majority_model,
        },
        "pg": pg,
        "pool": pool,
        "recovery": _recovery(data, pg),
        "clock": {
            "max_offset_s": max(_offsets(data), default=0.0),
            "quorum_ok": clock["quorum_ok"],
            "quorum": clock["quorum"],
            "total_mons": clock["total"],
            "quorum_mismatch": clock["mismatch"],
        },
        "mon": _mon(data),
        "mgr": _mgr(data),
        "orchestrator": orchestrator,
        "cephfs": cephfs,
        "events": events,
        "capacity": {
            "nearfull_pools": pool["nearfull_pools"],
            "recovery_pools": pool["recovery_pools"],
            "history": history_points,
        },
        "modules": {
            "risk": {name: value["risk"] for name, value in modules.items()},
            "messages": messages,
        },
    }
