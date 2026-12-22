"""Clock skew dei monitor e correlazione con il quorum.

Consuma time_sync.json (gia' raccolto) e lo incrocia con mon_dump.json e
con i pod MON Kubernetes. Distigue una causa tempo (R7) da un problema di
scheduling/processo MON (R8/R9).
"""

from ._common import as_dict, as_list, as_number

SKEW_THRESHOLD = 0.05  # secondi, default di mon_clock_drift_allowed

OFFSET_KEYS = ("offset", "clock_offset", "skew", "delta")


def _offsets(data):
    raw = data.get("time_sync")
    entries = []
    if isinstance(raw, dict):
        entries = as_list(raw.get("time_sync"), ("time_sync", "mons", "entries", "stats"))
        # Formato reale di 'ceph time-sync-status -f json':
        # {"time_skew_status": {"<mon>": {"skew": s, "latency": s, "health": ...}},
        #  "timechecks": {...}}. Prima non veniva riconosciuto.
        skew_map = raw.get("time_skew_status")
        if not entries and isinstance(skew_map, dict):
            for name, value in skew_map.items():
                if isinstance(value, dict):
                    entries.append(dict(value, mon=name))
        if not entries:
            # Formato {mon_name: offset}.
            for name, value in raw.items():
                if isinstance(value, (int, float)) and not isinstance(value, bool):
                    entries.append({"mon": name, "offset": value})
    else:
        entries = as_list(raw)

    result = []
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        name = entry.get("mon", entry.get("name", entry.get("daemon", "mon?")))
        for key in OFFSET_KEYS:
            if key in entry:
                value = as_number(entry[key])
                if "ms" in key:
                    value /= 1000.0
                result.append((str(name), value))
                break
    return result


def _quorum(data):
    dump = as_dict(data.get("mon_dump"))
    mons = as_list(dump.get("mons"), ("mons",))
    quorum = dump.get("quorum", [])
    quorum = {q for q in as_list(quorum) if isinstance(q, int) and not isinstance(q, bool)}
    return len(mons), quorum


def _quorum_status(data):
    """Dettaglio del quorum da quorum_status.json (Fase 2)."""
    raw = as_dict(data.get("quorum_status"))
    ranks = {q for q in as_list(raw.get("quorum")) if isinstance(q, int) and not isinstance(q, bool)}
    monmap = as_dict(raw.get("monmap"))
    mons = [m for m in as_list(monmap.get("mons"), ("mons",)) if isinstance(m, dict)]
    names = [str(m.get("name")) for m in mons if m.get("rank") in ranks]
    return ranks, names, monmap.get("epoch")


def analyze(data):
    result = {
        "name": "CLOCK / QUORUM",
        "risk": 0,
        "messages": [],
        "suggestions": [],
    }

    offsets = _offsets(data)
    total_mons, quorum = _quorum(data)
    required = total_mons // 2 + 1 if total_mons else 0
    quorum_ok = bool(required) and len(quorum) >= required

    if offsets:
        mon_name, worst = max(offsets, key=lambda item: abs(item[1]))
        result["messages"].append(f"Offset di clock massimo: {mon_name} {worst:.3f}s su {len(offsets)} monitor")
        if abs(worst) > SKEW_THRESHOLD:
            result["risk"] += 40
            result["messages"].append(f"CLOCK_SKEW oltre {SKEW_THRESHOLD:.3f}s rilevato")
            result["suggestions"].append("Verificare NTP/chrony sui monitor prima di cercare cause storage")
    else:
        result["messages"].append("Dati di sincronizzazione oraria non disponibili (time_sync.json)")

    if required:
        result["messages"].append(f"Quorum monitor: {len(quorum)}/{total_mons} (servono {required})")
        if not quorum_ok:
            result["risk"] += 50
            result["messages"].append("Quorum incompleto")
            result["suggestions"].append("Verificare connettivita' e demoni MON fuori quorum")

    qs_ranks, qs_names, epoch = _quorum_status(data)
    if qs_ranks:
        detail = ", ".join(qs_names) if qs_names else ", ".join(str(q) for q in sorted(qs_ranks))
        epoch_text = f", epoch {epoch}" if epoch is not None else ""
        result["messages"].append(f"quorum_status: {detail}{epoch_text}")
        if quorum and qs_ranks != quorum:
            result["risk"] += 20
            result["messages"].append("Quorum incoerente tra mon_dump.json e quorum_status.json")
            result["suggestions"].append("Verificare quale dei due snapshot e' piu' recente prima di agire sui MON")

    skew = any(abs(value) > SKEW_THRESHOLD for _, value in offsets)
    if quorum_ok and skew and len(quorum) < total_mons:
        result["messages"].append("Monitor fuori quorum con clock skew: causa tempo plausibile (R7)")
    if not quorum_ok and required and skew:
        result["messages"].append("Quorum incompleto con clock skew: causa tempo plausibile (R7)")
    elif not quorum_ok and required:
        pods = as_list(as_dict(data.get("mon_pods_k8s")).get("items"), ("items",))
        pending = [p for p in pods if isinstance(p, dict) and as_dict(p.get("status")).get("phase") == "Pending"]
        if pending:
            result["messages"].append("Pod MON Pending senza skew: verificare scheduling e nodo (R8/R9)")

    if result["risk"] == 0:
        result["messages"].append("Nessuna anomalia di clock o quorum rilevata")

    result["risk"] = min(result["risk"], 100)
    return result
