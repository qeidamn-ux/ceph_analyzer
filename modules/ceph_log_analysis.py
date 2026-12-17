"""Eventi dal log Ceph: restart daemon, errori e crash correlati.

Consuma ceph_log.json (gia' raccolto) e lo incrocia con crash.json e
health_detail.json. Le righe mostrate vengono troncate e redatte per non
riportare eventuali segreti presenti nei messaggi di log.
"""

import re

from ._common import LOG_WINDOW_HOURS, as_dict, as_list, split_log_lines

RESTART_WORDS = ("restart", "shutdown", "starting", "stopped", "killed", "oom")
ERROR_WORDS = ("error", "failed", "timeout", "refused", "corrupt")
SENSITIVE = re.compile(r"(key|secret|password|passphrase)\s*[:=]\s*\S+", re.I)


def _lines(data):
    result = []
    for entry in as_list(data.get("ceph_log"), ("logs", "entries", "messages")):
        if isinstance(entry, str):
            text = entry
        elif isinstance(entry, dict):
            text = entry.get("message", entry.get("msg", entry.get("log", "")))
        else:
            continue
        if not isinstance(text, str):
            continue
        result.append(text)
    return result


def _sample(lines):
    cleaned = []
    for line in lines[:5]:
        text = SENSITIVE.sub(r"\1=<redacted>", line).strip()
        cleaned.append(text[:160])
    return cleaned


def analyze(data):
    result = {
        "name": "CEPH LOG / EVENTS",
        "risk": 0,
        "messages": [],
        "suggestions": [],
    }

    all_lines = _lines(data)
    if not all_lines:
        result["messages"].append("Log Ceph non disponibili (ceph_log.json assente o vuoto)")
        return result
    # Solo eventi recenti e non gia' rientrati pesano sul rischio.
    lines, resolved = split_log_lines(data)

    restarts = [line for line in lines if any(w in line.lower() for w in RESTART_WORDS)]
    errors = [line for line in lines if any(w in line.lower() for w in ERROR_WORDS)]
    crashes = as_list(data.get("crash"), ("crash", "crashes"))

    result["messages"].append(f"Righe di log analizzate: {len(all_lines)}")
    if resolved:
        old_errors = [line for line in resolved if any(w in line.lower() for w in ERROR_WORDS)]
        result["messages"].append(
            f"{len(resolved)} righe gia' rientrate (prima dell'ultimo 'Cluster is now healthy' "
            f"o piu' vecchie di {LOG_WINDOW_HOURS} ore): non contano nel rischio"
            + (f"; errori rientrati: {len(old_errors)}" if old_errors else "")
        )

    if restarts:
        result["risk"] += 15
        result["messages"].append("Restart/shutdown daemon rilevati nei log: " + "; ".join(_sample(restarts)))
        result["suggestions"].append(
            "Verificare perche' i daemon sono ripartiti prima di attribuire la causa alla cache MDS"
        )

    if errors:
        result["risk"] += 20
        result["messages"].append("Errori nei log: " + "; ".join(_sample(errors)))
        result["suggestions"].append("Verificare i log completi con 'ceph log last'")

    if crashes and errors:
        result["risk"] += 15
        result["messages"].append(f"Crash ({len(crashes)}) ed errori nei log nello stesso snapshot (R15)")

    checks = as_dict(as_dict(data.get("health_detail")).get("checks"))
    if "BLUESTORE_SLOW_OP_ALERT" in checks and errors and not restarts:
        result["messages"].append("Slow op con errori log ma senza restart: valutare se l'evento e' transitorio (R3)")

    if result["risk"] == 0:
        result["messages"].append("Nessun evento critico rilevato nei log")

    result["risk"] = min(result["risk"], 100)
    return result
