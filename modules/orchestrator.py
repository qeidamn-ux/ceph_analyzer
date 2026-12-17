"""Moduli MGR, orchestratore cephadm e contesto Rook/NFS.

Consuma mgr_modules.json, orch_*.json e nfs_cluster_ls.json, già raccolti
ma inutilizzati. Riconosce i comandiorch non applicabili a cluster Rook
per evitare falsi positivi (R11).
"""

from ._common import as_dict, as_list, as_number, data_hosts

GOOD_STATUS = {"running", "ok", "completed", "created", "active", "healthy"}
BAD_WORDS = ("error", "stopped", "failed", "inactive", "down")


def _module_state(data):
    raw = data.get("mgr_modules")
    enabled, disabled = set(), set()
    if isinstance(raw, dict):
        enabled = {str(item) for item in as_list(raw.get("enabled_modules"), ("enabled_modules",))}
        disabled = {str(item) for item in as_list(raw.get("disabled_modules"), ("disabled_modules",))}
        for entry in as_list(raw.get("modules"), ("modules",)):
            if not isinstance(entry, dict):
                continue
            name = str(entry.get("name", entry.get("module_name", "")))
            if not name:
                continue
            (enabled if entry.get("enabled") else disabled).add(name)
    else:
        for entry in as_list(raw):
            if isinstance(entry, str):
                enabled.add(entry)
            elif isinstance(entry, dict):
                name = str(entry.get("name", entry.get("module_name", "")))
                if name:
                    (enabled if entry.get("enabled") else disabled).add(name)
    return enabled, disabled


# 'ceph orch ps -f json' (cephadm) scrive 'status' come intero
# (DaemonDescriptionStatus) e il testo in 'status_desc'.
ORCH_STATUS = {-2: "unknown", -1: "error", 0: "stopped", 1: "running", 2: "starting"}


def _daemon_status(entry):
    desc = entry.get("status_desc")
    status = entry.get("status", entry.get("state", ""))
    if isinstance(status, int) and not isinstance(status, bool):
        text = ORCH_STATUS.get(status, str(status))
        if isinstance(desc, str) and desc and text != "running":
            text = f"{text}: {desc}"
        return text.lower()
    if isinstance(desc, str) and desc and not status:
        return desc.lower()
    return str(status).lower()


def _offline_hosts(data):
    hosts = as_list(data.get("orch_host_ls"), ("hosts", "items"))
    return [
        str(h.get("hostname", h.get("addr", "?")))
        for h in hosts
        if isinstance(h, dict) and str(h.get("status", "")).lower() in ("offline", "maintenance")
    ]


def _daemons_on(data, hosts):
    if not hosts:
        return set()
    names = set()
    for entry in as_list(data.get("orch_ps"), ("daemons", "items", "ps")):
        if isinstance(entry, dict) and entry.get("hostname") in hosts:
            names.add(str(entry.get("daemon_name", entry.get("name", ""))))
    return names


def _bad_daemons(data):
    raw = data.get("orch_ps")
    daemons = as_list(raw, ("daemons", "items", "ps"))
    bad = []
    for entry in daemons:
        if not isinstance(entry, dict):
            continue
        status = _daemon_status(entry)
        if any(word in status for word in BAD_WORDS) and status not in GOOD_STATUS:
            name = entry.get("daemon_name", entry.get("name", entry.get("id", "?")))
            bad.append(f"{name} ({status})")
    return bad


def _clusters(data):
    raw = data.get("nfs_cluster_ls")
    if isinstance(raw, dict):
        raw = as_list(raw.get("clusters"), ("clusters", "items"))
    return [item for item in as_list(raw) if isinstance(item, (str, int))]


def analyze(data):
    result = {
        "name": "ORCHESTRATOR / MGR MODULES",
        "risk": 0,
        "messages": [],
        "suggestions": [],
    }

    enabled, disabled = _module_state(data)
    bad = _bad_daemons(data)
    clusters = _clusters(data)
    mgr = as_dict(data.get("mgr_dump"))
    pods = as_list(as_dict(data.get("mon_pods_k8s")).get("items"), ("items",))
    is_rook = bool(pods)
    has_orch = bool(_bad_daemons(data) or data.get("orch_ls") or data.get("orch_host_ls"))

    if not enabled and not disabled and not has_orch and not clusters:
        result["messages"].append(
            "Dati orchestratore/moduli MGR non disponibili (mgr_modules.json / orch_*.json assenti)"
        )
        return result

    if enabled or disabled:
        result["messages"].append(f"Moduli MGR attivi: {len(enabled)}; disattivati: {len(disabled)}")

    offline = _offline_hosts(data)
    with_data = data_hosts(data)
    # I daemon di un host offline sono una conseguenza dell'host, non un
    # guasto a se': si contano solo nell'allarme host (niente doppio conteggio).
    bad = [b for b in bad if b.split(" ")[0] not in _daemons_on(data, offline)]
    if bad:
        result["risk"] += 35
        result["messages"].append("Daemon cephadm non in stato running: " + ", ".join(bad[:5]))
        result["suggestions"].append("Verificare 'ceph orch ps' e riavviare i daemon interessati")

    if offline:
        critical = [h for h in offline if not with_data or h in with_data]
        result["risk"] += 20 if critical else 5
        label = "" if critical else " (senza OSD ne' MON: nessun impatto sui dati Ceph)"
        result["messages"].append("Host cephadm offline/maintenance: " + ", ".join(offline) + label)
        result["suggestions"].append("Verificare 'ceph orch host ls' e lo stato del nodo")

    if clusters and "nfs" in disabled:
        result["risk"] += 25
        result["messages"].append(
            f"Cluster NFS {', '.join(str(c) for c in clusters)} presente ma modulo 'nfs' disattivato"
        )
        result["suggestions"].append("Abilitare il modulo MGR 'nfs' se il servizio e' atteso")

    if mgr.get("available") is False:
        result["risk"] += 15
        result["messages"].append("MGR non disponibile: moduli e orchestratore possono essere inattivi")

    mgr_stat = as_dict(data.get("mgr_stat"))
    if mgr_stat:
        active = mgr_stat.get("active", mgr_stat.get("active_name", "?"))
        standby = int(as_number(mgr_stat.get("num_standby", mgr_stat.get("standbys", 0))))
        result["messages"].append(f"mgr stat: attivo {active}, standby {standby}")
        if mgr_stat.get("available") is False and mgr.get("available") is not False:
            result["risk"] += 15
            result["messages"].append("MGR non disponibile secondo mgr_stat.json")
        if "num_standby" in mgr_stat and standby == 0:
            result["risk"] += 15
            result["messages"].append("Nessun MGR standby: il guasto del MGR attivo blocca moduli e orch")
            result["suggestions"].append("Verificare la configurazione degli standby MGR")

    if is_rook and not has_orch:
        result["messages"].append("Cluster Rook rilevato: i comandi 'ceph orch' non sono applicabili (R11)")
    elif not is_rook and not has_orch:
        result["messages"].append("Nessun daemon cephadm rilevato dai file orch_*.json")

    if result["risk"] == 0:
        result["messages"].append("Nessuna anomalia di orchestrazione rilevata")

    result["risk"] = min(result["risk"], 100)
    return result
