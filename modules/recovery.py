"""Recovery, PG bloccati e OSD che impediscono il peering.

Consuma progress.json, pg_dump_stuck.json e osd_blocked_ops.json. Correlazione R4: recovery ferma
con OSD nearfull va trattata come mancanza di spazio, non come repair.
"""

from ._common import as_list, blocking_osds, nearfull_osds, stuck_pgs

NEARFULL = 85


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


def analyze(data):
    result = {
        "name": "RECOVERY / BLOCKED OPS",
        "risk": 0,
        "messages": [],
        "suggestions": [],
    }

    stuck = stuck_pgs(data.get("pg_dump_stuck"))
    progress = _active_progress(data)
    blocking = blocking_osds(data.get("osd_blocked_ops"))
    nearfull = nearfull_osds(data.get("osd_df"), NEARFULL)

    if not stuck and not progress and not blocking:
        result["messages"].append("Dati di recovery/blocco non disponibili o nessun blocco rilevato")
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

    if blocking:
        result["risk"] += 25
        detail = ", ".join(f"osd.{osd_id} ({count} PG)" for osd_id, count in blocking[:5])
        result["messages"].append(f"OSD che bloccano il peering di altri OSD: {detail}")
        result["suggestions"].append("Verificare stato e rete degli OSD elencati da 'ceph osd blocked-by'")

    if nearfull and (stuck or progress or blocking):
        result["risk"] += 20
        result["messages"].append("Blocco/recovery con OSD nearfull: " + ", ".join(nearfull[:5]))
        result["suggestions"].append("Liberare o aggiungere capacita' prima di eseguire repair/reweight (R4)")

    result["risk"] = min(result["risk"], 100)
    return result
