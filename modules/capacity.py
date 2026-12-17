"""Capacita' per pool, autoscale e tasso di recovery.

Consuma file gia' raccolti da collect.sh ma non ancora analizzati:
df_detail.json, pool_autoscale.json, pool_stats.json. Non emette azioni
automatiche: segnala solo lo stato e le correlazioni con la recovery.
"""

from ._common import as_dict, as_list, as_number, used_percent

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

    autoscale = {}
    for entry in as_list(data.get("pool_autoscale"), ("pools", "entries")):
        if not isinstance(entry, dict):
            continue
        autoscale[_pool_name(entry)] = entry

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

        settings = autoscale.get(name, {})
        target = settings.get("target_size_bytes", settings.get("target_size"))
        mode = settings.get("autoscale_mode", settings.get("mode"))
        used = as_dict(pool.get("stats")).get("bytes_used")
        if target is not None and used is not None:
            limit = as_number(target)
            if limit and as_number(used) > limit * 1.2:
                result["risk"] += 15
                result["messages"].append(f"Pool '{name}': utilizzo oltre il target di autoscale")
        if isinstance(mode, str) and mode.lower() == "off" and target is not None:
            result["messages"].append(f"Pool '{name}': target impostato ma autoscaler disattivato (sizing manuale)")

    recovery_pools = []
    for entry in as_list(data.get("pool_stats"), ("pools", "stats")):
        if not isinstance(entry, dict):
            continue
        rates = as_dict(entry.get("recovery_rate"))
        rate = as_number(rates.get("read_bps", rates.get("write_bps")))
        if rate > 0:
            recovery_pools.append(_pool_name(entry))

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
