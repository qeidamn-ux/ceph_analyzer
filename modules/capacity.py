"""Capacita' per pool, autoscale e tasso di recovery.

Consuma df_detail.json, pool_autoscale.json, pool_stats.json. Non emette azioni
automatiche: segnala solo lo stato e le correlazioni con la recovery.
"""

from ._common import as_dict, as_list, as_number, autoscale_settings, recovering_pools, used_percent

NEARFULL = 80
FULL = 90


def _pool_name(entry):
    for key in ("name", "pool_name"):
        value = entry.get(key)
        if isinstance(value, str):
            return value
    return "N/A"


def _occupation(pool):
    stats = as_dict(pool.get("stats"))
    # 'percent_used' e' il valore calcolato da Ceph (colonna %USED di
    # 'ceph df'): bytes_used / (bytes_used + spazio RAW disponibile).
    # Va preferito: 'bytes_used' e' RAW (x3 con size=3) mentre 'max_avail'
    # e' gia' NETTO (diviso per la replica), quindi bytes_used/(bytes_used +
    # max_avail) sovrastimava l'occupazione (30% reale -> ~56%, nearfull
    # all'80% gia' con ~57% reale).
    raw = stats.get("percent_used")
    if raw is not None:
        value = as_number(raw)
        return value if value > 1 else value * 100
    stored = stats.get("stored")
    available = stats.get("max_avail")
    if stored is not None and available is not None:
        # entrambi netti: confronto omogeneo
        return used_percent(stored, available)
    # Ultimo fallback (snapshot sintetici/vecchi senza percent_used e stored).
    used = stats.get("bytes_used", stats.get("bytes_used_bytes"))
    if used is not None and available is not None:
        return used_percent(used, available)
    return None


def analyze(data):
    result = {
        "name": "CAPACITY / AUTOSCALER",
        "risk": 0,
        "messages": [],
        "suggestions": [],
    }

    df = as_dict(data.get("df"))
    pools = [p for p in as_list(df.get("pools"), ("pools",)) if isinstance(p, dict)]
    if not pools:
        # Compatibilita' con snapshot in cui 'stats' e' dentro pool_detail.
        pools = [
            p for p in as_list(data.get("pool_detail")) if isinstance(p, dict) and isinstance(p.get("stats"), dict)
        ]

    if not pools:
        result["messages"].append("Dati di capacita' per pool non disponibili (df_detail.json assente o vuoto)")
        return result

    autoscale = autoscale_settings(data.get("pool_autoscale"))

    nearfull = []
    for pool in pools:
        name = _pool_name(pool)
        pct = _occupation(pool)
        if pct is None:
            result["messages"].append(f"Pool '{name}': occupazione non disponibile")
            continue

        result["messages"].append(f"Pool '{name}': occupazione {pct:.1f}%")
        if pct >= FULL:
            result["risk"] += 60
            nearfull.append(name)
            result["messages"].append(f"Pool '{name}': QUASI PIENO (>={FULL}%)")
            result["suggestions"].append(f"Liberare o espandere il pool {name} prima dell'interruzione I/O")
        elif pct >= NEARFULL:
            result["risk"] += 30
            nearfull.append(name)
            result["messages"].append(f"Pool '{name}': nearfull (>={NEARFULL}%)")
            result["suggestions"].append(f"Pianificare l'espansione di {name}")

        settings = autoscale.get(name)
        if settings and settings["target"]:
            # target_size_bytes serve all'autoscaler per calcolare i PG: non e'
            # una quota. Superarlo significa PG dimensionati su un dato vecchio.
            if settings["used"] > settings["target"] * 1.2:
                result["risk"] += 10
                result["messages"].append(f"Pool '{name}': dati oltre il target_size_bytes usato per calcolare i PG")
                result["suggestions"].append(f"Aggiornare target_size_bytes del pool {name} alla dimensione attesa")
            if settings["mode"] == "off":
                result["messages"].append(f"Pool '{name}': target impostato ma autoscaler disattivato (sizing manuale)")

    recovery_pools = recovering_pools(data.get("pool_stats"))
    if recovery_pools:
        result["messages"].append("Recovery/backfill attivo su: " + ", ".join(recovery_pools))
        if nearfull:
            result["risk"] += 15
            result["messages"].append("Recovery in corso con pool nearfull: possibile blocco per mancanza di spazio")
            result["suggestions"].append("Verificare spazio disponibile prima di forzare repair o reweight")

    if result["risk"] == 0:
        result["messages"].append("Nessuna soglia di capacita' superata")

    result["risk"] = min(result["risk"], 100)
    return result
