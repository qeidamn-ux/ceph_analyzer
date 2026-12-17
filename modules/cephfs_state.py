"""Stato runtime CephFS: rank MDS, standby, client e laggy daemon.

Consuma fs_status.json, fs_dump.json e mds_dump.json, già raccolti ma non
utilizzati. Fornisce il contesto runtime alle correlazioni MDS/CSI senza
modificare i moduli piu' specifici.
"""

from ._common import as_dict, as_list, as_number

ACTIVE = "active"
STANDBY = "standby"


def _filesystems(data, key):
    raw = data.get(key)
    if isinstance(raw, dict):
        for nested_key in ("fsmap", "filesystems", "fs_map"):
            nested = raw.get(nested_key)
            if isinstance(nested, dict):
                found = as_list(nested.get("filesystems"), ("filesystems",))
                if found:
                    return [fs for fs in found if isinstance(fs, dict)]
            elif isinstance(nested, list):
                return [fs for fs in nested if isinstance(fs, dict)]
    return [fs for fs in as_list(raw) if isinstance(fs, dict)]


def _ranks(filesystem):
    mdsmap = as_dict(filesystem.get("mdsmap"))
    ranks = as_list(mdsmap.get("in"), ("in", "ranks", "up"))
    result = []
    for entry in ranks:
        if isinstance(entry, dict):
            result.append(
                {
                    "rank": entry.get("rank"),
                    "state": str(entry.get("state", "")).lower(),
                    "name": entry.get("name", entry.get("daemon", "mds?")),
                }
            )
    return result


def analyze(data):
    result = {
        "name": "CEPHFS STATE / CLIENTS",
        "risk": 0,
        "messages": [],
        "suggestions": [],
    }

    filesystems = _filesystems(data, "fs_status")
    dumps = _filesystems(data, "fs_dump")
    mds_dump = as_dict(data.get("mds_dump"))

    if not filesystems and not dumps and not mds_dump:
        result["messages"].append(
            "Dati di stato CephFS non disponibili (fs_status.json / fs_dump.json / mds_dump.json assenti)"
        )
        return result

    standby_by_fs = {}
    for fs in filesystems:
        name = str(fs.get("name", fs.get("fs_name", "N/A")))
        ranks = _ranks(fs)
        active = [r for r in ranks if ACTIVE in r["state"]]
        standby = [r for r in ranks if STANDBY in r["state"]]
        standby_by_fs[name] = len(standby)

        clients = len(as_list(fs.get("clients"), ("clients",)))
        if not clients:
            clients = int(as_number(fs.get("num_clients")))

        result["messages"].append(f"FS '{name}': rank attivi {len(active)}, standby {len(standby)}, client {clients}")
        if ranks and not active:
            result["risk"] += 60
            result["messages"].append(f"FS '{name}': nessun rank MDS attivo")
            result["suggestions"].append(f"Verificare lo stato dei daemon MDS di {name}")
        elif ranks and not standby:
            result["risk"] += 15
            result["messages"].append(f"FS '{name}': nessun MDS standby rilevato")

        if clients and not as_dict(data.get("mds_session_ls_by_daemon")):
            result["messages"].append(
                f"FS '{name}': client presenti ma sessioni per-daemon non raccolte (dati non disponibili)"
            )

    for fs in dumps:
        name = str(fs.get("name", fs.get("fs_name", "N/A")))
        wanted = int(as_number(fs.get("standby_count_wanted")))
        actual = standby_by_fs.get(name)
        if wanted and actual is not None and actual < wanted:
            result["risk"] += 20
            result["messages"].append(f"FS '{name}': standby {actual}/{wanted} richiesti")
            result["suggestions"].append("Verificare la configurazione degli standby-replay")

    laggy = []
    for entry in as_list(mds_dump.get("in"), ("in", "ranks", "up")):
        if not isinstance(entry, dict):
            continue
        state = str(entry.get("state", "")).lower()
        if entry.get("laggy") is True or "laggy" in state:
            laggy.append(str(entry.get("name", entry.get("rank", "?"))))
    if laggy:
        result["risk"] += 35
        result["messages"].append("MDS laggy rilevati: " + ", ".join(laggy))
        result["suggestions"].append("Verificare carico e connettivita' dei daemon MDS laggy")

    if result["risk"] == 0:
        result["messages"].append("Stato CephFS coerente con i dati raccolti")

    result["risk"] = min(result["risk"], 100)
    return result
