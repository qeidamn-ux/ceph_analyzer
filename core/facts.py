"""Normalizzazione dei fatti per il motore di correlazione (Fase 3).

Questo modulo NON emette diagnosi e NON suggerisce azioni: trasforma i raw
JSON raccolti (e, quando disponibili, i messaggi dei moduli già eseguiti) in
un dizionario stabile con chiavi esplicite. Le regole in ``correlator.py``
lavorano solo su questo dizionario.

Tutti i parser sono difensivi: un file vuoto, troncato o in un formato
leggermente diverso tra Reef e Squid non deve far cadere l'intero report.
"""

import re

from modules._common import split_log_lines

OSD_RE = re.compile(r"osd\.(\d+)")
CLIENT_RE = re.compile(r"client\.(\d+)")

ERROR_WORDS = ("error", "failed", "timeout", "refused", "corrupt")
RESTART_WORDS = ("restart", "shutdown", "starting", "stopped", "killed", "oom")
NEARFULL = 85
SLOW_MS = 100
SKEW_THRESHOLD = 0.1

# chiave dei fatti -> file del collector (per leggere l'esito nel manifest)
COLLECTED_FILES = {
    "ceph_log": "ceph_log.json",
    "crash": "crash.json",
    "pg_dump_stuck": "pg_dump_stuck.json",
    "osd_blocked_ops": "osd_blocked_ops.json",
    "nfs_cluster_ls": "nfs_cluster_ls.json",
    "progress": "progress.json",
}


def as_dict(value):
    return value if isinstance(value, dict) else {}


def as_list(value, wrapper_keys=()):
    if isinstance(value, list):
        return value
    if isinstance(value, dict):
        for key in wrapper_keys:
            nested = value.get(key)
            if isinstance(nested, list):
                return nested
    return []


def as_number(value, default=0):
    if isinstance(value, bool):
        return default
    if isinstance(value, (int, float)):
        return value
    if isinstance(value, str):
        try:
            return float(value.strip())
        except ValueError:
            return default
    return default


def median(values):
    numbers = sorted(as_number(value) for value in values)
    if not numbers:
        return 0.0
    middle = len(numbers) // 2
    if len(numbers) % 2:
        return numbers[middle]
    return (numbers[middle - 1] + numbers[middle]) / 2


def used_percent(used, available):
    used = max(as_number(used), 0)
    available = max(as_number(available), 0)
    total = used + available
    return (100.0 * used / total) if total else 0.0


def _text(entry):
    if isinstance(entry, str):
        return entry
    if isinstance(entry, dict):
        value = entry.get("message", entry.get("msg", entry.get("log", "")))
        return value if isinstance(value, str) else ""
    return ""


def _latencies(raw):
    """Mappa {id_osd: commit+apply} da osd_perf / osd_perf_sample2."""
    stats = as_dict(as_dict(raw).get("osdstats"))
    infos = as_list(stats.get("osd_perf_infos"), ("osd_perf_infos",))
    result = {}
    for info in infos:
        if not isinstance(info, dict) or info.get("id") is None:
            continue
        if isinstance(info["id"], bool):
            continue
        perf = as_dict(info.get("perf_stats"))
        commit = as_number(perf.get("commit_latency_ms"))
        apply = as_number(perf.get("apply_latency_ms"))
        result[str(info["id"])] = commit + apply
    return result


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


def _metadata(data):
    raw = data.get("osd_metadata")
    if isinstance(raw, dict):
        raw = as_list(raw.get("osd_metadata"), ("osds", "nodes", "metadata"))
    result = {}
    for entry in as_list(raw):
        if not isinstance(entry, dict) or entry.get("id") is None:
            continue
        result[str(entry["id"])] = {
            "host": entry.get("host", entry.get("hostname")),
            "model": entry.get("device_model", entry.get("model")),
            "class": entry.get("device_class", entry.get("class")),
        }
    return result


def _device_classes(data):
    raw = data.get("device_class")
    result = {}
    if isinstance(raw, dict):
        nodes = as_list(raw.get("nodes"), ("nodes", "classes"))
        if nodes:
            for node in nodes:
                if not isinstance(node, dict):
                    continue
                name = str(node.get("name", ""))
                if name.startswith("osd."):
                    result[name[4:]] = node.get("class", node.get("device_class"))
            return result
        for name, value in raw.items():
            if not str(name).startswith("osd."):
                continue
            result[str(name)[4:]] = value.get("class", value.get("device_class")) if isinstance(value, dict) else value
    return result


def _host_map(data):
    result = {}
    for node in as_list(as_dict(data.get("osd_tree")).get("nodes"), ("nodes",)):
        if not isinstance(node, dict) or str(node.get("type", "")).lower() != "host":
            continue
        host = node.get("name", "host?")
        for child in as_list(node.get("children"), ("children", "items", "osds")):
            if not isinstance(child, bool):
                result[str(child)] = host
    return result


def _nearfull_osds(osd_df):
    nodes = as_list(as_dict(osd_df).get("nodes"), ("nodes",))
    result = []
    for node in nodes:
        if not isinstance(node, dict) or str(node.get("type", "")).lower() != "osd":
            continue
        total = as_number(node.get("kb"))
        if total <= 0:
            continue
        used = as_number(node.get("kb_used"))
        pct = used_percent(used, total - used)
        if pct >= NEARFULL:
            result.append(f"osd.{node.get('id', '?')} ({pct:.0f}%)")
    return result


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
    summary = as_dict(as_dict(data.get("pg_stat")).get("pg_summary"))
    degraded = inconsistent = 0
    for entry in as_list(summary.get("num_pg_by_state"), ("states",)):
        if not isinstance(entry, dict):
            continue
        name = str(entry.get("name", entry.get("state_name", ""))).lower()
        count = int(as_number(entry.get("num", entry.get("count", 0))))
        if "degraded" in name:
            degraded += count
        if "inconsistent" in name:
            inconsistent += count
    return {"degraded": degraded, "inconsistent": inconsistent, "stuck": _stuck(data)}


def _stuck(data):
    raw = data.get("pg_dump_stuck")
    counts = {}
    if isinstance(raw, dict):
        nested = raw.get("stuck", raw)
        if isinstance(nested, dict):
            for key, value in nested.items():
                if isinstance(value, list) and value:
                    counts[str(key)] = len(value)
                elif isinstance(value, (int, float)) and not isinstance(value, bool) and value:
                    counts[str(key)] = int(value)
    for entry in as_list(raw):
        if isinstance(entry, dict):
            kind = str(entry.get("stuck_type", entry.get("state", "unknown")))
            counts[kind] = counts.get(kind, 0) + 1
    return counts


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

    autoscale_off = []
    target_exceeded = []
    raw_autoscale = data.get("pool_autoscale")
    entries = as_list(raw_autoscale, ("pools", "entries"))
    if isinstance(raw_autoscale, dict) and not entries:
        entries = [{"name": name, **as_dict(value)} for name, value in raw_autoscale.items()]
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        name = _pool_name(entry)
        mode = entry.get("autoscale_mode", entry.get("mode"))
        target = entry.get("target_size_bytes", entry.get("target_size"))
        if isinstance(mode, str) and mode.lower() == "off" and target is not None:
            autoscale_off.append(name)
        used = _used_bytes(pools, name)
        if target is not None and used and as_number(target) and used > as_number(target) * 1.2:
            target_exceeded.append(name)

    scrub_disabled = []
    pgp_mismatch = []
    for name, payload in sorted(as_dict(data.get("pool_settings_by_pool")).items()):
        cfg = payload if isinstance(payload, dict) else {}
        for key in ("settings", "pool_settings", "values"):
            nested = as_dict(cfg.get(key))
            if nested:
                cfg = nested
                break
        if cfg.get("noscrub") is True or cfg.get("nodeep_scrub") is True:
            scrub_disabled.append(name)
        pg_num = int(as_number(cfg.get("pg_num")))
        pgp_num = int(as_number(cfg.get("pgp_num")))
        if pg_num and pgp_num and pgp_num < pg_num:
            pgp_mismatch.append(name)

    recovery_pools = []
    for entry in as_list(data.get("pool_stats"), ("pools", "stats")):
        if not isinstance(entry, dict):
            continue
        rates = as_dict(entry.get("recovery_rate"))
        if as_number(rates.get("read_bps", rates.get("write_bps"))) > 0:
            recovery_pools.append(_pool_name(entry))

    return {
        "redundancy": redundancy,
        "occupancy_pct": occupancy,
        "nearfull_pools": [name for name, pct in occupancy.items() if pct >= NEARFULL],
        "autoscale_off": autoscale_off,
        "target_exceeded": target_exceeded,
        "scrub_disabled": scrub_disabled,
        "pgp_mismatch": pgp_mismatch,
        "recovery_pools": recovery_pools,
    }


def _used_bytes(pools, name):
    for pool in pools:
        if isinstance(pool, dict) and _pool_name(pool) == name:
            return as_number(as_dict(pool.get("stats")).get("bytes_used"))
    return 0


def _recovery(data, stuck):
    raw = data.get("osd_blocked_ops")
    blocked = 0
    if isinstance(raw, dict):
        for key in ("ops", "blocked_ops", "blocked_by", "entries"):
            nested = raw.get(key)
            if isinstance(nested, list):
                blocked = len(nested)
                break
    if not blocked:
        blocked = len(as_list(raw))

    active = []
    for item in as_list(data.get("progress"), ("progress", "events", "items")):
        if not isinstance(item, dict):
            continue
        fraction = item.get("progress")
        if fraction is None or (isinstance(fraction, (int, float)) and fraction < 1):
            active.append(str(item.get("message", item.get("description", "operazione in corso"))))

    return {
        "blocked": blocked,
        "active": active,
        "stalled": bool((stuck or blocked) and not active),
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
    quorum = {q for q in as_list(dump.get("quorum")) if isinstance(q, int) and not isinstance(q, bool)}

    status = as_dict(data.get("quorum_status"))
    monmap = as_dict(status.get("monmap"))
    status_mons = [m for m in as_list(monmap.get("mons"), ("mons",)) if isinstance(m, dict)]
    status_quorum = {q for q in as_list(status.get("quorum")) if isinstance(q, int) and not isinstance(q, bool)}
    if status_quorum:
        quorum, mons = status_quorum, status_mons or mons

    total = len(mons)
    required = total // 2 + 1 if total else 0
    return {
        "quorum": sorted(quorum),
        "total": total,
        "quorum_ok": bool(required) and len(quorum) >= required,
        "mismatch": bool(
            status_quorum
            and quorum
            and status_quorum
            != {q for q in as_list(dump.get("quorum")) if isinstance(q, int) and not isinstance(q, bool)}
        ),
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


def _mgr_modules(data):
    raw = data.get("mgr_modules")
    enabled, disabled = set(), set()
    if isinstance(raw, dict):
        enabled = {str(x) for x in as_list(raw.get("enabled_modules"), ("enabled_modules",))}
        disabled = {str(x) for x in as_list(raw.get("disabled_modules"), ("disabled_modules",))}
        for entry in as_list(raw.get("modules"), ("modules",)):
            if isinstance(entry, dict) and entry.get("name"):
                (enabled if entry.get("enabled") else disabled).add(str(entry["name"]))
    else:
        for entry in as_list(raw):
            if isinstance(entry, str):
                enabled.add(entry)
            elif isinstance(entry, dict) and entry.get("name"):
                (enabled if entry.get("enabled") else disabled).add(str(entry["name"]))
    return enabled, disabled


def _mgr(data):
    enabled, disabled = _mgr_modules(data)
    mgr = as_dict(data.get("mgr_dump"))
    stat = as_dict(data.get("mgr_stat"))
    available = stat.get("available", mgr.get("available", None))
    standby = int(
        as_number(stat.get("num_standby", stat.get("standbys", len(as_list(mgr.get("standbys"), ("standbys",))))))
    )
    return {
        "available": available,
        "active": stat.get("active", stat.get("active_name", mgr.get("active_name", "?"))),
        "standby": standby,
        "enabled_modules": sorted(enabled),
        "disabled_modules": sorted(disabled),
    }


def _orchestrator(data, manifest):
    ceph_cmd = str(manifest.get("ceph_command", "")) if isinstance(manifest, dict) else ""
    mon_pods = as_list(as_dict(data.get("mon_pods_k8s")).get("items"), ("items",))
    is_rook = bool(mon_pods) or "kubectl" in ceph_cmd or "rook" in ceph_cmd.lower()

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
    clusters = [str(x) for x in as_list(raw_nfs) if isinstance(x, (str, int))]

    return {
        "is_rook": is_rook,
        "ceph_cmd": ceph_cmd,
        "stopped_daemons": stopped,
        "nfs_clusters": clusters,
        "cephadm_data": bool(data.get("orch_ls") or data.get("orch_host_ls") or stopped),
    }


def _events(data):
    # come il modulo CEPH LOG: solo eventi recenti e non rientrati
    lines, _resolved = split_log_lines(data)
    lower = [line.lower() for line in lines]
    errors = [line for line, text in zip(lines, lower) if any(word in text for word in ERROR_WORDS)]
    restarts = [line for line, text in zip(lines, lower) if any(word in text for word in RESTART_WORDS)]
    pvc = [line for line, text in zip(lines, lower) if "pvc" in text and ("pending" in text or "failedmount" in text)]
    failed_mount = [line for line, text in zip(lines, lower) if "failedmount" in text]
    return {
        "log_lines": len(lines),
        "log_errors": errors,
        "log_restarts": restarts,
        "pvc_pending": pvc,
        "failed_mount": failed_mount,
        "crashes": len(as_list(data.get("crash"), ("crash", "crashes"))),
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


def _cache_started_at(data):
    result = {}
    for pod in as_list(as_dict(data.get("mds_pods_k8s")).get("items"), ("items",)):
        if not isinstance(pod, dict):
            continue
        name = str(as_dict(pod.get("metadata")).get("name", ""))
        for container in as_list(as_dict(pod.get("status")).get("containerStatuses"), ("containerStatuses",)):
            if not isinstance(container, dict) or container.get("name") != "mds":
                continue
            running = as_dict(as_dict(container.get("state")).get("running"))
            if running.get("startedAt"):
                result[name] = running["startedAt"]
    return result


def _cephfs(data, events, module_messages):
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

    clients = 0
    for source in (data.get("fs_status"), data.get("fs_dump")):
        raw = as_dict(source)
        for fs in as_list(raw.get("fsmap"), ("fsmap",)) or as_list(raw.get("filesystems"), ("filesystems",)):
            if not isinstance(fs, dict):
                continue
            clients += len(as_list(fs.get("clients"), ("clients",)))
            clients += int(as_number(fs.get("num_clients")))
    if not clients and isinstance(data.get("fs_status"), list):
        for fs in data["fs_status"]:
            if isinstance(fs, dict):
                clients += len(as_list(fs.get("clients"), ("clients",)))
                clients += int(as_number(fs.get("num_clients")))

    perf = as_dict(data.get("mds_perf_dump_by_daemon"))
    trim_stalled = False
    for dump in perf.values():
        log = as_dict(as_dict(dump).get("mds_log"))
        evadd = as_number(log.get("evadd"))
        evtrm = as_number(log.get("evtrm"))
        if evadd > 0 and evtrm == 0:
            trim_stalled = True
    if any(
        "nessun trim osservato" in m or "trim ratio cumulativo basso" in m
        for m in module_messages.get("MDS REPLAY LAG", [])
    ):
        trim_stalled = True

    growing = []
    trend_messages = module_messages.get("MDS CACHE TREND", [])
    for message in trend_messages:
        if "crescita monotona" not in message:
            continue
        daemon = message.strip("[] ").split("]")[0]
        if daemon:
            growing.append(daemon)

    mds_restarts = [line for line in events["log_restarts"] if "mds" in line.lower()]
    for pod in as_list(as_dict(data.get("mds_pods_k8s")).get("items"), ("items",)):
        metadata = as_dict(pod.get("metadata")) if isinstance(pod, dict) else {}
        name = str(metadata.get("name", ""))
        if name and "mds" in name.lower():
            for container in as_list(as_dict(pod.get("status")).get("containerStatuses"), ("containerStatuses",)):
                state = as_dict(as_dict(container).get("state"))
                if as_dict(state.get("terminated")).get("reason") in ("OOMKilled", "Error"):
                    mds_restarts.append(f"{name}: OOMKilled/Error")

    return {
        "cache_growing": growing,
        "cache_started_at": _cache_started_at(data),
        "trim_stalled": trim_stalled,
        "blocked_reqids": blocked,
        "old_blocked_reqids": old_blocked,
        "session_ids": sessions,
        "csi_sessions_missing": bool(clients and not as_dict(data.get("mds_session_ls_by_daemon"))),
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
                "nearfull_osds": _nearfull_osds(snap.get("osd_df")),
                "latency_ms": _latencies(snap.get("osd_perf")),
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
    manifest = as_dict(data.get("manifest"))

    latency = _latencies(data.get("osd_perf"))
    second = _latencies(data.get("osd_perf_sample2"))
    median_ms = median(list(latency.values()))
    slow = sorted(oid for oid, value in latency.items() if value > SLOW_MS)
    for message in messages.get("BLUESTORE SLOW OPS", []):
        slow.extend(OSD_RE.findall(message))
    slow = sorted(set(slow), key=lambda x: int(x) if x.isdigit() else x)

    outliers = set()
    for message in messages.get("BLUESTORE SLOW OPS", []) + messages.get("HARDWARE / DEVICE CLASS", []):
        if "OUTLIER ISOLATO" in message or "OUTLIER" in message:
            outliers.update(OSD_RE.findall(message))
    if not outliers and median_ms > 0:
        outliers = {oid for oid, value in latency.items() if value > median_ms * 5}
    worsening = sorted(oid for oid, value in second.items() if oid in latency and value > latency[oid])
    improving = sorted(
        oid for oid, value in second.items() if oid in latency and outliers and oid in outliers and value < latency[oid]
    )

    metadata = _metadata(data)
    classes = _device_classes(data)
    hosts = _host_map(data)
    for oid, info in metadata.items():
        hosts.setdefault(oid, info.get("host"))
        if info.get("class"):
            classes.setdefault(oid, info["class"])
    models = {oid: info["model"] for oid, info in metadata.items() if info.get("model")}
    model_counts = {}
    for model in models.values():
        model_counts[str(model)] = model_counts.get(str(model), 0) + 1
    majority_model = max(model_counts, key=model_counts.get) if model_counts else None

    shared = False
    for message in messages.get("HARDWARE / DEVICE CLASS", []):
        if "possibile bottleneck condiviso" in message or "stessa classe/host" in message:
            shared = True
    if not shared and len(slow) > 1:
        host_values = {hosts.get(oid) for oid in slow if hosts.get(oid)}
        class_values = {classes.get(oid) for oid in slow if classes.get(oid)}
        shared = len(host_values) <= 1 or len(class_values) <= 1

    clock = _quorum(data)
    events = _events(data)
    pool = _pool_facts(data)
    stuck = _stuck(data)
    orchestrator = _orchestrator(data, manifest)
    cephfs = _cephfs(data, events, messages)

    stat = as_dict(data.get("osd_stat"))
    latency_jump = bool(second and any(value > latency[oid] * 3 for oid, value in second.items() if oid in latency))
    if not second:
        history_latencies = [point["latency_ms"] for point in _history_context(history)]
        if len(history_latencies) >= 2:
            old, recent = history_latencies[-2], history_latencies[-1]
            latency_jump = any(recent.get(oid, 0) > old.get(oid, 0) * 3 and recent.get(oid, 0) > 0 for oid in old)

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
            "outlier_osds": sorted(outliers, key=lambda x: int(x) if x.isdigit() else x),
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
            "nearfull": stat.get("full") is True or stat.get("nearfull") is True,
            "nearfull_osds": _nearfull_osds(data.get("osd_df")),
            "nearfull_hosts": _nearfull_hosts(data.get("osd_df_tree")),
            "host_by_osd": {k: v for k, v in hosts.items() if v},
            "class_by_osd": {k: v for k, v in classes.items() if v},
            "model_by_osd": models,
            "majority_model": majority_model,
        },
        "pg": _pg(data),
        "pool": pool,
        "recovery": _recovery(data, stuck),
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
            "history": _history_context(history),
        },
        "modules": {
            "risk": {name: value["risk"] for name, value in modules.items()},
            "messages": messages,
        },
    }
