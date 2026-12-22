"""Stato runtime CephFS: rank, standby, client e daemon laggy.

Consuma fs_dump.json (o mds_stat.json) e i client di fs_status.json: dà il
contesto alle correlazioni MDS/CSI. fs_dump viene dai MON, quindi resta
disponibile anche con il MGR giu'; fs_status no.
"""

from ._common import as_dict, cephfs_filesystems


def analyze(data):
    result = {
        "name": "CEPHFS STATE / CLIENTS",
        "risk": 0,
        "messages": [],
        "suggestions": [],
    }

    filesystems = cephfs_filesystems(data)
    if not filesystems:
        result["messages"].append(
            "Dati di stato CephFS non disponibili o nessun filesystem (fs_dump.json / mds_stat.json)"
        )
        return result

    for fs in filesystems:
        name = fs["name"]
        clients = "n/d" if fs["clients"] is None else fs["clients"]
        result["messages"].append(
            f"FS '{name}': rank attivi {len(fs['active'])}, standby {fs['standby']} "
            f"(di cui standby-replay {len(fs['standby_replay'])}), client {clients}"
        )

        if not fs["active"]:
            result["risk"] += 60
            result["messages"].append(f"FS '{name}': nessun rank MDS attivo")
            result["suggestions"].append(f"Verificare lo stato dei daemon MDS di {name}")
        elif fs["standby"] == 0:
            result["risk"] += 15
            result["messages"].append(f"FS '{name}': nessun MDS standby rilevato")
        if fs["wanted"] and 0 < fs["standby"] < fs["wanted"]:
            result["risk"] += 20
            result["messages"].append(f"FS '{name}': standby {fs['standby']}/{fs['wanted']} richiesti")
            result["suggestions"].append("Aggiungere MDS standby o ridurre standby_count_wanted")

        for key, label in (("damaged", "danneggiati"), ("failed", "falliti")):
            if fs[key]:
                result["risk"] += 60
                result["messages"].append(f"FS '{name}': rank {label}: {', '.join(str(r) for r in fs[key])}")
                result["suggestions"].append(f"Verificare 'ceph fs status {name}' e i log degli MDS")

        if fs["laggy"]:
            result["risk"] += 35
            result["messages"].append(f"FS '{name}': MDS laggy: " + ", ".join(fs["laggy"]))
            result["suggestions"].append("Verificare carico e connettivita' dei daemon MDS laggy")

        if fs["clients"] and not as_dict(data.get("mds_session_ls_by_daemon")):
            result["messages"].append(
                f"FS '{name}': client presenti ma sessioni per-daemon non raccolte (dati non disponibili)"
            )

    if result["risk"] == 0:
        result["messages"].append("Stato CephFS coerente con i dati raccolti")

    result["risk"] = min(result["risk"], 100)
    return result
