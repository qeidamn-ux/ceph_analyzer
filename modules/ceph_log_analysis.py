"""Eventi dal log Ceph: restart daemon, errori e crash correlati.

Consuma ceph_log.json (gia' raccolto) e lo incrocia con crash.json e
health_detail.json. Le righe mostrate vengono troncate e redatte per non
riportare eventuali segreti presenti nei messaggi di log.
"""

import re

from ._common import LOG_WINDOW_HOURS, as_dict, as_list, log_errors, log_restarts, new_crashes, split_log_lines

# Il riavvio di un MGR e' un failover normale: si riporta senza pesarlo.
MGR_RESTART = re.compile(r"\bmanager daemon\b|\bmgr[. ]", re.I)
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

    restarts = log_restarts(lines)
    mgr_restarts = [line for line in restarts if MGR_RESTART.search(line)]
    restarts = [line for line in restarts if line not in mgr_restarts]
    errors = log_errors(lines)
    crashes = new_crashes(data.get("crash"))

    result["messages"].append(f"Righe di log analizzate: {len(all_lines)}")
    if resolved:
        old_errors = log_errors(resolved)
        result["messages"].append(
            f"{len(resolved)} righe gia' rientrate (prima dell'ultimo 'Cluster is now healthy' "
            f"o piu' vecchie di {LOG_WINDOW_HOURS} ore): non contano nel rischio"
            + (f"; errori rientrati: {len(old_errors)}" if old_errors else "")
        )

    if mgr_restarts:
        result["messages"].append("Riavvii/failover MGR (nessun peso): " + "; ".join(_sample(mgr_restarts)))

    if restarts:
        result["risk"] += 15
        result["messages"].append("Restart/shutdown daemon rilevati nei log: " + "; ".join(_sample(restarts)))
        result["suggestions"].append(
            "Verificare se i riavvii erano voluti (manutenzione, upgrade) prima di cercarne la causa"
        )

    if errors:
        result["risk"] += 20
        result["messages"].append("Errori nei log: " + "; ".join(_sample(errors)))
        result["suggestions"].append("Verificare i log completi con 'ceph log last'")

    if crashes and errors:
        result["risk"] += 15
        result["messages"].append(f"Crash ({len(crashes)}) ed errori nei log nello stesso snapshot")

    checks = as_dict(as_dict(data.get("health_detail")).get("checks"))
    if "BLUESTORE_SLOW_OP_ALERT" in checks and errors and not restarts:
        result["messages"].append("Slow op con errori log ma senza restart: valutare se l'evento e' transitorio (R3)")

    if result["risk"] == 0:
        result["messages"].append("Nessun evento critico rilevato nei log")

    result["risk"] = min(result["risk"], 100)
    return result
