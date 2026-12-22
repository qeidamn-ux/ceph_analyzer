from ._common import as_dict, is_rook


def analyze(data):

    result = {"name": "MGR", "risk": 0, "messages": [], "suggestions": []}

    mgr_dump_raw = data.get("mgr_dump", {})
    mgr_dump = mgr_dump_raw if isinstance(mgr_dump_raw, dict) else {}

    if not mgr_dump:
        result["risk"] = 25
        result["messages"].append("Dati MGR non disponibili (mgr_dump.json assente o vuoto)")
        result["suggestions"].append("Verificare la raccolta di mgr_dump.json")
        return result

    active = mgr_dump.get("active_name", "")
    active_available = mgr_dump.get("available", True)
    standbys_raw = mgr_dump.get("standbys", [])
    standbys = standbys_raw if isinstance(standbys_raw, list) else []

    if not active:
        result["risk"] += 60
        result["messages"].append("Nessun MGR attivo: statistiche PG, bilanciamento e orchestratore sono fermi")
        result["suggestions"].append("Verificare: ceph mgr stat")
    elif active_available is False:
        result["risk"] += 50
        result["messages"].append(f"MGR attivo {active} non disponibile (available=false)")
        result["suggestions"].append("Verificare: ceph mgr stat e i log del demone mgr")
    elif as_dict(data.get("manifest")).get("mgr_responding") is False:
        # Per i MON e' attivo, ma i suoi comandi sono scaduti in raccolta.
        result["risk"] += 60
        result["messages"].append(f"MGR attivo {active} bloccato: non risponde ai comandi raccolti")
        result["suggestions"].append(f"Verificare i log del MGR; per passare allo standby: ceph mgr fail {active}")
    else:
        result["messages"].append(f"MGR attivo: {active}")

    # Uno standby con available=false non e' un failover reale.
    available_standbys = []
    for s in standbys:
        if not isinstance(s, dict):
            continue
        if s.get("available", True) is not False:
            available_standbys.append(s)

    if len(available_standbys) == 0:
        result["risk"] += 15
        result["messages"].append("Nessun MGR standby disponibile (single point of failure)")
        if is_rook(data):
            result["suggestions"].append("Aggiungere un secondo MGR: spec.mgr.count: 2 nella risorsa CephCluster")
        else:
            result["suggestions"].append("Aggiungere un secondo MGR (con cephadm: ceph orch apply mgr 2)")
    else:
        result["messages"].append(f"{len(available_standbys)} MGR standby disponibili")

    result["risk"] = min(result["risk"], 100)
    return result
