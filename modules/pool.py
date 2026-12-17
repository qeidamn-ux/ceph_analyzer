def _as_count(value):
    """Converte in numero intero un conteggio proveniente dal JSON Ceph."""
    if isinstance(value, bool):
        return 0
    if isinstance(value, (int, float)):
        return int(value)
    return 0


def _state_name(entry):
    """Nome dello stato PG, compatibile con i formati vecchi e Reef/Squid."""
    if not isinstance(entry, dict):
        return ""
    for key in ("name", "state_name", "state"):
        value = entry.get(key)
        if isinstance(value, str):
            return value
    return ""


def analyze(data):
    result = {"name": "POOL", "risk": 0, "messages": [], "suggestions": []}

    # Recupero pool_detail e pg_stat per il controllo incrociato
    pools = data.get("pool_detail", [])
    if not isinstance(pools, list):
        pools = []
    pg_stat_raw = data.get("pg_stat", {})
    pg_stat = pg_stat_raw if isinstance(pg_stat_raw, dict) else {}

    # Check inconsistenze per decidere la gravità della Replica 2x
    pg_summary_raw = pg_stat.get("pg_summary", {})
    pg_summary = pg_summary_raw if isinstance(pg_summary_raw, dict) else {}
    states = pg_summary.get("num_pg_by_state", []) or pg_stat.get("pgs_by_state", [])
    if not isinstance(states, list):
        states = []
    has_inconsistent = any("inconsistent" in _state_name(s) for s in states)

    if not pools:
        result["risk"] = 25
        result["messages"].append("Nessun dato sui pool trovato (dati non disponibili)")
        result["suggestions"].append("Verificare la raccolta di pool_detail.json")
        return result

    valid_pools = 0
    invalid_pools = 0
    for p in pools:
        if not isinstance(p, dict):
            invalid_pools += 1
            continue
        valid_pools += 1
        p_name = p.get("pool_name", "N/A")
        size = _as_count(p.get("size", 3))
        min_size = _as_count(p.get("min_size", 2))

        # Rischio Single Point of Failure (Size 1)
        if size == 1:
            result["risk"] += 40
            result["messages"].append(f"Pool '{p_name}' size=1: NESSUNA RIDONDANZA")
            result["suggestions"].append(f"Portare replica size a 3 per il pool {p_name}")

        # Rischio Replica 2x (Tie-break)
        elif size == 2:
            if has_inconsistent:
                result["risk"] += 30
                result["messages"].append(f"Pool '{p_name}' size=2 con INCONSISTENZA attiva (Pericolo Repair)")
                result["suggestions"].append(f"ATTENZIONE: Repair su {p_name} con size=2 può causare perdita dati")
            else:
                result["risk"] += 10
                result["messages"].append(f"Pool '{p_name}' usa replica 2x (Sconsigliato)")

        # Controllo min_size
        if min_size < 2 and size >= 2:
            result["risk"] += 15
            result["messages"].append(f"Pool '{p_name}' ha min_size < 2 (Rischio I/O su singola replica)")
            result["suggestions"].append(f"Impostare min_size=2 su pool {p_name}")

    if valid_pools == 0:
        result["risk"] = 25
        result["messages"].append("Dati pool non disponibili (nessuna voce valida in pool_detail.json)")
        result["suggestions"].append("Verificare il contenuto di pool_detail.json")
    else:
        if invalid_pools:
            result["messages"].append(f"{invalid_pools} voci pool non valide ignorate (dati non disponibili)")
        if result["risk"] == 0:
            result["messages"].append(f"Analizzati {valid_pools} pool: Configurazione repliche e sicurezza OK")

    result["risk"] = min(result["risk"], 100)
    return result
