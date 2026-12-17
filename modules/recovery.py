"""Recovery, PG bloccati e operazioni bloccate lato OSD.

Consuma progress.json, pg_dump_stuck.json e osd_blocked_ops.json, già
prodotti dal collector ma mai analizzati. Correlazione R4: recovery ferma
con OSD nearfull va trattata come mancanza di spazio, non come repair.
"""

from ._common import as_dict, as_list, as_number, used_percent

NEARFULL = 85


def _stuck_counts(data):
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
        if not isinstance(entry, dict):
            continue
        kind = str(entry.get("stuck_type", entry.get("state", "unknown")))
        counts[kind] = counts.get(kind, 0) + 1
    return counts


def _active_progress(data):
    items = as_list(data.get("progress"), ("progress", "events", "items"))
    active = []
    for item in items:
        if not isinstance(item, dict):
            continue
        message = str(item.get("message", item.get("description", "")))
        fraction = item.get("progress")
        if fraction is None or (isinstance(fraction, (int, float)) and fraction < 1):
            active.append(message or "operazione in corso")
    return active


def _blocked_count(data):
    raw = data.get("osd_blocked_ops")
    for key in ("ops", "blocked_ops", "blocked_by", "entries"):
        nested = as_dict(raw).get(key)
        if isinstance(nested, list):
            return len(nested)
    return len(as_list(raw))


def _nearfull_osds(data):
    nodes = as_list(as_dict(data.get("osd_df")).get("nodes"), ("nodes",))
    nearfull = []
    for node in nodes:
        if not isinstance(node, dict) or str(node.get("type", "")).lower() != "osd":
            continue
        total_kb = as_number(node.get("kb"))
        if total_kb <= 0:
            continue
        pct = used_percent(node.get("kb_used"), total_kb - as_number(node.get("kb_used")))
        if pct >= NEARFULL:
            nearfull.append(f"osd.{node.get('id', '?')} ({pct:.0f}%)")
    return nearfull


def analyze(data):
    result = {
        "name": "RECOVERY / BLOCKED OPS",
        "risk": 0,
        "messages": [],
        "suggestions": [],
    }

    stuck = _stuck_counts(data)
    progress = _active_progress(data)
    blocked = _blocked_count(data)
    nearfull = _nearfull_osds(data)

    if not stuck and not progress and not blocked:
        result["messages"].append("Dati di recovery/blocco non disponibili o nessuna operazione bloccata rilevata")
        if nearfull:
            result["messages"].append("OSD nearfull rilevati anche senza recovery attiva: " + ", ".join(nearfull[:5]))
        return result

    if stuck:
        total = sum(stuck.values())
        detail = ", ".join(f"{kind}={count}" for kind, count in sorted(stuck.items()))
        result["risk"] += 40
        result["messages"].append(f"PG bloccati: {total} ({detail})")
        result["suggestions"].append("Verificare 'ceph pg dump_stuck' e lo stato degli OSD acting")

    if progress:
        result["risk"] += 15
        result["messages"].append("Recovery/backfill attivo: " + "; ".join(progress[:3]))

    if blocked:
        result["risk"] += 25
        result["messages"].append(f"Operazioni bloccate lato OSD: {blocked}")
        result["suggestions"].append("Verificare 'ceph osd blocked-by' e i lock sui pool")

    if nearfull and (stuck or progress or blocked):
        result["risk"] += 20
        result["messages"].append("Blocco/recovery con OSD nearfull: " + ", ".join(nearfull[:5]))
        result["suggestions"].append("Liberare o aggiungere capacita' prima di eseguire repair/reweight (R4)")

    result["risk"] = min(result["risk"], 100)
    return result
