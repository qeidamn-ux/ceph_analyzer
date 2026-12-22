def _as_count(value):
    """Converte in numero intero un conteggio proveniente dal JSON Ceph."""
    if isinstance(value, bool):
        return 0
    if isinstance(value, (int, float)):
        return int(value)
    return 0


def _state_name(entry):
    """Nome dello stato PG, compatibile con i formati Ceph vecchi e Reef/Squid.

    'ceph pg stat -f json' usa 'name'/'num' dentro pg_summary.num_pg_by_state;
    'ceph -s -f json' usa 'state_name'/'count' dentro pgmap.pgs_by_state.
    """
    if not isinstance(entry, dict):
        return ""
    for key in ("name", "state_name", "state"):
        value = entry.get(key)
        if isinstance(value, str):
            return value
    return ""


def _state_count(entry):
    """Conteggio di uno stato PG, compatibile con 'num' e 'count'."""
    if not isinstance(entry, dict):
        return 0
    for key in ("num", "count"):
        value = entry.get(key)
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            return int(value)
    return 0


def analyze(data):
    result = {"name": "PG", "risk": 0, "messages": [], "suggestions": []}

    # Navigazione sicura nella struttura JSON
    pg_stat_raw = data.get("pg_stat", {})
    pg_stat = pg_stat_raw if isinstance(pg_stat_raw, dict) else {}
    pg_dump_raw = data.get("pg_dump", {})
    pg_dump = pg_dump_raw if isinstance(pg_dump_raw, dict) else {}

    # Estrazione stati (spesso sotto 'pg_summary' o direttamente in 'pgs_by_state')
    pg_summary_raw = pg_stat.get("pg_summary", {})
    pg_summary = pg_summary_raw if isinstance(pg_summary_raw, dict) else {}
    states = pg_summary.get("num_pg_by_state", []) or pg_stat.get("pgs_by_state", [])
    if not isinstance(states, list):
        states = []
    num_pgs = _as_count(pg_summary.get("num_pgs", pg_stat.get("num_pgs", 0)))

    # Conteggio stati critici
    degraded = sum(_state_count(s) for s in states if "degraded" in _state_name(s))
    stuck = sum(_state_count(s) for s in states if "stuck" in _state_name(s))
    inconsistent_count = sum(_state_count(s) for s in states if "inconsistent" in _state_name(s))

    # PG NON attivi: I/O bloccato sui dati che contengono. Sono gli stati
    # piu' gravi e prima non venivano contati ('stuck' non e' uno stato PG:
    # e' una classificazione di 'pg dump_stuck', quindi quel controllo non
    # scattava mai).
    def _inactive(name):
        parts = set(name.split("+"))
        if parts & {"down", "incomplete", "stale", "unknown"}:
            return True
        return "active" not in parts

    inactive = sum(_state_count(s) for s in states if _state_name(s) and _inactive(_state_name(s)))
    # PG attivi ma non clean (remapped/backfill/recovery/undersized): normali
    # durante l'aggiunta di nodi o un ribilanciamento, ma non "ottimali".
    not_clean = sum(
        _state_count(s)
        for s in states
        if _state_name(s) and _state_name(s) != "active+clean" and not _inactive(_state_name(s))
    )

    if inactive > 0:
        result["risk"] += 60
        result["messages"].append(
            f"CRITICO: {inactive} PG non attivi (down/incomplete/peering/stale/unknown): I/O bloccato"
        )
        result["suggestions"].append(
            "Eseguire 'ceph pg dump_stuck inactive' e 'ceph health detail'; verificare OSD/host giu'"
        )

    # Analisi Degradation/Stuck
    if degraded > 0:
        result["risk"] += 20
        result["messages"].append(f"Rilevati {degraded} PG in stato degraded/unclean")
        result["suggestions"].append("Verificare lo stato di recovery e backfill con 'ceph -s'")

    if stuck > 0:
        result["risk"] += 20
        result["messages"].append(f"Rilevati {stuck} PG in stato stuck (bloccati)")
        result["suggestions"].append("Eseguire: ceph pg dump_stuck per identificare i PG bloccati")

    # Analisi Inconsistenze
    if inconsistent_count > 0:
        result["risk"] += 40
        result["messages"].append(f"CRITICO: Rilevate {inconsistent_count} inconsistenze nei PG")

        # Dettaglio dal pg_dump
        pg_map = pg_dump.get("pg_map", {})
        if not isinstance(pg_map, dict):
            pg_map = {}
        pg_stats_detail = pg_map.get("pg_stats", []) or pg_dump.get("pg_stats", [])
        if not isinstance(pg_stats_detail, list):
            pg_stats_detail = []
        for pg in pg_stats_detail:
            if not isinstance(pg, dict):
                continue
            state = pg.get("state", "")
            if "inconsistent" in state if isinstance(state, str) else False:
                pg_id = pg.get("pgid", "N/A")
                acting = pg.get("acting", [])
                if not isinstance(acting, list):
                    acting = []
                primary = acting[0] if acting else "unknown"
                result["messages"].append(f" -> PG inconsistente: {pg_id} (OSD Primario: {primary})")

        result["suggestions"].append(
            "Prima capire quale copia e' errata: 'rados list-inconsistent-obj <pg_id> --format=json-pretty' "
            "e SMART/log degli OSD coinvolti"
        )
        result["suggestions"].append(
            "Solo dopo, 'ceph pg repair <pg_id>' sul singolo PG: su un disco che sta cedendo la riparazione "
            "va fatta dopo averlo escluso"
        )

    # 'pg stat' riporta misplaced_objects/_total/_ratio solo quando ce ne sono.
    misplaced_objects = _as_count(pg_summary.get("misplaced_objects", 0))
    ratio = pg_summary.get("misplaced_ratio")
    if not isinstance(ratio, (int, float)) or isinstance(ratio, bool):
        total = _as_count(pg_summary.get("misplaced_total", 0))
        ratio = misplaced_objects / total if total else 0

    if misplaced_objects > 0:
        # Un oggetto misplaced ha tutte le sue copie, solo nel posto sbagliato:
        # e' lavoro in corso (nodo aggiunto, reweight), non un rischio per i dati.
        text = f"{misplaced_objects} oggetti misplaced ({ratio:.1%})"
        if ratio < 0.05:
            result["messages"].append(f"{text}: normale durante un ribilanciamento")
        else:
            result["risk"] += 10
            result["messages"].append(f"{text}: ribilanciamento ampio in corso")
            result["suggestions"].append("Seguire l'avanzamento con 'ceph -s'; se non cala verificare gli OSD")
    if not_clean > 0 and not degraded:
        result["messages"].append(
            f"{not_clean} PG attivi ma non clean (remapped/backfill/recovery): "
            "atteso durante aggiunta nodi o ribilanciamento"
        )
    if result["risk"] == 0 and num_pgs > 0 and not_clean == 0 and inactive == 0:
        result["messages"].append(f"Tutti i {num_pgs} PG sono in stato ottimale (active+clean)")

    result["risk"] = min(result["risk"], 100)
    return result
