"""Stato globale degli OSD: up/in, nearfull e utilizzo per host.

Consuma osd_stat.json e osd_df_tree.json (Fase 2). Incrocia i conteggi
del cluster con la capacita' per bucket, senza ripetere l'analisi dei singoli
OSD gia' presente in rados.py.
"""

from ._common import as_dict, as_list, as_number, used_percent

HOST_NEARFULL = 85


def _nodes(data, key):
    raw = data.get(key)
    if isinstance(raw, dict):
        return [n for n in as_list(raw.get("nodes"), ("nodes",)) if isinstance(n, dict)]
    return [n for n in as_list(raw) if isinstance(n, dict)]


def analyze(data):
    result = {
        "name": "CLUSTER STATE / OSD STAT",
        "risk": 0,
        "messages": [],
        "suggestions": [],
    }

    stat = as_dict(data.get("osd_stat"))
    hosts = _nodes(data, "osd_df_tree")

    if not stat and not hosts:
        result["messages"].append("Dati di stato OSD non disponibili (osd_stat.json / osd_df_tree.json assenti)")
        return result

    if stat:
        total = int(as_number(stat.get("num_osds")))
        up = int(as_number(stat.get("num_up_osds")))
        inside = int(as_number(stat.get("num_in_osds")))
        if total:
            result["messages"].append(f"OSD totali {total}, up {up}, in {inside}")
        if total and up < total:
            result["risk"] += 25
            result["messages"].append(f"OSD down: {total - up} su {total}")
            result["suggestions"].append("Verificare gli OSD down prima di attribuire la causa ai PG degradati")
        if total and inside < total:
            result["risk"] += 15
            result["messages"].append(f"OSD out: {total - inside} su {total}")
        if stat.get("full") is True or stat.get("nearfull") is True:
            result["risk"] += 40
            result["messages"].append("Cluster full/nearfull secondo osd stat")
            result["suggestions"].append("Liberare capacita' prima di pianificare recovery o reweight")

    nearfull_hosts = []
    for node in hosts:
        if str(node.get("type", "")).lower() != "host":
            continue
        total_kb = as_number(node.get("kb"))
        if total_kb <= 0:
            continue
        used = as_number(node.get("kb_used"))
        pct = used_percent(used, total_kb - used)
        if pct >= HOST_NEARFULL:
            nearfull_hosts.append(f"{node.get('name', 'host?')} ({pct:.0f}%)")
    if nearfull_hosts:
        result["risk"] += 20
        result["messages"].append("Host con utilizzo elevato: " + ", ".join(nearfull_hosts[:5]))
        result["suggestions"].append("Verificare la distribuzione CRUSH: un host pieno puo' bloccare la recovery")
    elif hosts:
        result["messages"].append("Nessun host con utilizzo elevato in osd df tree")

    if result["risk"] == 0:
        result["messages"].append("Stato OSD coerente con i dati raccolti")

    result["risk"] = min(result["risk"], 100)
    return result
