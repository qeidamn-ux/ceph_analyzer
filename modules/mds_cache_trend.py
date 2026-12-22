"""
modules/mds_cache_trend.py
-----------------------------
Confronta lo stato della cache MDS (numero di 'items') tra lo snapshot
corrente e alcuni snapshot storici precedenti, per distinguere crescita
STRUTTURALE (monotona, vedi mds_replay_lag.py) da oscillazioni normali.

CORREZIONE IMPORTANTE (lezione da indagine reale, agosto 2026): un
confronto ingenuo tra snapshot puo' sembrare "oscillante" anche quando la
crescita e' in realta' monotona, se nel mezzo e' avvenuto un OOM/restart
del daemon — un restart azzera la cache, quindi "prima" e "dopo" sembrano
valori scollegati anche se ENTRAMBI i tratti (pre e post restart) crescono
correttamente in modo monotono. Con un ciclo di crash-loop di ~50 minuti
come quello osservato in produzione/sviluppo su questo progetto, e' molto
probabile che una finestra di storico di poche ore attraversi piu' di un
restart.

Per evitare questo falso negativo, il modulo ricava l'ora di avvio del
processo da `uptime` di 'ceph tell mds.<nome> status' (vale ovunque: cephadm,
bare metal, Rook) o, negli snapshot che non lo contengono, da `startedAt` del
container (mds_pods_k8s). Raggruppa i punti per "incarnazione" del processo e
valuta la monotonia SOLO tra quelli avviati alla stessa ora dello snapshot
corrente (cioe' nessun restart e' avvenuto tra quei punti e ora). Punti
precedenti a un restart vengono esclusi dal calcolo di monotonia, non
scartati silenziosamente: si segnala quanti ce n'erano e perche' sono
stati esclusi.

Facts-only: si attiva solo se sono presenti dati di cache nello snapshot
corrente. Se manca lo storico o l'ora di avvio, degrada esplicitamente
invece di dedurre un trend da dati insufficienti.
"""

import datetime

from ._common import as_dict, as_number, config_value

# L'ora di avvio e' calcolata come "ora dello snapshot - uptime": la raccolta
# dura minuti, quindi due snapshot dello stesso processo non danno lo stesso
# valore al secondo.
SAME_START_TOLERANCE_S = 300


# Un MDS appena avviato riempie la cache da zero: la crescita e' un problema
# solo quando si avvicina al limite di memoria configurato.
DEFAULT_CACHE_LIMIT = 4 * 1024**3
NEAR_LIMIT = 0.5


def _cache_usage(data, daemon):
    """Quota di mds_cache_memory_limit in uso, None se i byte mancano."""
    pool = as_dict(as_dict(as_dict(data.get("mds_cache_status_by_daemon")).get(daemon)).get("pool"))
    used = as_number(pool.get("bytes"))
    limit = as_number(config_value(data, "mds_cache_memory_limit")) or DEFAULT_CACHE_LIMIT
    return used / limit if used > 0 else None


def _epoch(text):
    if not isinstance(text, str):
        return None
    try:
        stamp = datetime.datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=datetime.timezone.utc)
    return stamp.timestamp()


def _process_start(mds_status, manifest, pods_k8s, daemon):
    """Ora di avvio del processo MDS (epoch), None se non ricavabile."""
    uptime = as_number(as_dict(as_dict(mds_status).get(daemon)).get("uptime"))
    taken_at = _epoch(as_dict(manifest).get("timestamp_utc"))
    if uptime > 0 and taken_at is not None:
        return taken_at - uptime
    return _epoch(_get_started_at(pods_k8s, daemon))


def _get_started_at(pods_k8s, daemon_short_name):
    """Estrae lo startedAt del container 'mds' per il pod che corrisponde
    al daemon (matching per sottostringa nel nome pod, es. 'ccdfs-a' in
    'rook-ceph-mds-ccdfs-a-8cc6df745-28x9v'). None se non trovato."""
    if not isinstance(pods_k8s, dict):
        return None
    items = pods_k8s.get("items", [])
    if not isinstance(items, list):
        return None
    for pod in items:
        if not isinstance(pod, dict):
            continue
        metadata = pod.get("metadata", {})
        name = metadata.get("name", "") if isinstance(metadata, dict) else ""
        if not isinstance(name, str) or daemon_short_name not in name:
            continue
        status = pod.get("status", {})
        container_statuses = status.get("containerStatuses", []) if isinstance(status, dict) else []
        if not isinstance(container_statuses, list):
            continue
        for cs in container_statuses:
            if not isinstance(cs, dict) or cs.get("name") != "mds":
                continue
            state = cs.get("state", {})
            running = state.get("running", {}) if isinstance(state, dict) else {}
            if isinstance(running, dict) and running.get("startedAt"):
                return running["startedAt"]
    return None


def _cache_items(cache_status, daemon):
    """Estrae il conteggio 'items' della cache per un daemon.
    None se il dato non e' verificabile (formato inatteso)."""
    if not isinstance(cache_status, dict):
        return None
    status = cache_status.get(daemon)
    if not isinstance(status, dict):
        return None
    pool = status.get("pool", {})
    if not isinstance(pool, dict):
        return None
    items = pool.get("items", 0)
    if isinstance(items, (int, float)) and not isinstance(items, bool):
        return items
    if isinstance(items, str):
        try:
            return float(items)
        except ValueError:
            return None
    return None


def analyze(data, history_snapshots=None):
    """
    data: snapshot corrente (stesso formato di data/latest_run caricato
          dal DataLoader), deve contenere 'mds_cache_status_by_daemon' e
          idealmente 'mds_pods_k8s'.
    history_snapshots: lista di dict {"cache_status", "pods_k8s", "mds_status",
          "manifest"} relativi agli snapshot storici precedenti, dal piu' vecchio al
          piu' recente, ESCLUSO quello corrente. Fornita dall'orchestratore
          via loader.load_history_cache_status(). Se None o vuota, il
          modulo degrada esplicitamente.
    """
    result = {
        "name": "MDS CACHE TREND",
        "risk": 0,
        "messages": [],
        "suggestions": [],
        "signals": {"cache_growing": []},
    }

    current_cache = data.get("mds_cache_status_by_daemon", {})
    current_pods = data.get("mds_pods_k8s", {})

    if not isinstance(current_cache, dict) or not current_cache:
        result["messages"].append("Dati cache status MDS non disponibili nello snapshot corrente (facts-only, skip).")
        return result

    if history_snapshots is not None and not isinstance(history_snapshots, list):
        history_snapshots = None

    if not history_snapshots:
        result["messages"].append(
            "Storico multi-snapshot non disponibile: impossibile verificare "
            "il trend della cache. Un singolo snapshot non distingue una "
            "crescita strutturale da un'oscillazione temporanea — servono "
            "almeno 2-3 raccolte precedenti (data/history/). Non trattare "
            "l'assenza di questo modulo come 'nessun problema': verificare "
            "manualmente se necessario con letture ripetute di "
            "'ceph fs status' a distanza di alcuni minuti."
        )
        return result

    for daemon in sorted(current_cache, key=str):
        items_now = _cache_items(current_cache, daemon)
        if items_now is None:
            result["messages"].append(
                f"[{daemon}] cache items non verificabile nello snapshot corrente (formato inatteso), skip."
            )
            continue
        if items_now == 0:
            continue

        current_started_at = _process_start(
            data.get("mds_status_by_daemon"), data.get("manifest"), current_pods, daemon
        )
        if current_started_at is None:
            # Senza ora di avvio del processo corrente non possiamo distinguere
            # un trend reale da un restart: non calcolare e non suggerire
            # che l'assenza di segnale significhi stabilita'.
            result["messages"].append(
                f"[{daemon}] ora di avvio del processo non disponibile "
                f"nello snapshot corrente: impossibile escludere restart nel "
                f"mezzo. Trend non calcolato (non interpretare come assenza "
                f"di crescita)."
            )
            continue

        # Costruiamo la serie SOLO con i punti storici che condividono lo
        # stessa ora di avvio del processo corrente (nessun restart nel mezzo).
        # Punti con ora diversa (o mancante) appartengono a
        # un'incarnazione precedente e vengono esclusi dal calcolo, ma
        # contati per trasparenza.
        same_incarnation_series = []
        excluded_older_incarnation = 0
        excluded_no_pod_data = 0

        for snap in history_snapshots:
            if not isinstance(snap, dict):
                continue
            prev_items = _cache_items(snap.get("cache_status", {}), daemon)
            if prev_items is None:
                continue

            prev_started_at = _process_start(
                snap.get("mds_status"), snap.get("manifest"), snap.get("pods_k8s", {}), daemon
            )
            if prev_started_at is None:
                excluded_no_pod_data += 1
                continue
            if abs(prev_started_at - current_started_at) <= SAME_START_TOLERANCE_S:
                same_incarnation_series.append(prev_items)
            else:
                excluded_older_incarnation += 1

        same_incarnation_series.append(items_now)

        if excluded_no_pod_data > 0:
            result["messages"].append(
                f"[{daemon}] {excluded_no_pod_data} punti storici senza "
                f"ora di avvio del processo esclusi; trend valutato solo sui punti "
                f"con incarnazione verificabile."
            )

        if len(same_incarnation_series) < 3:
            note = ""
            if excluded_older_incarnation > 0:
                note = (
                    f" ({excluded_older_incarnation} punti storici esclusi "
                    f"perche' appartenenti a un'incarnazione precedente del "
                    f"processo, prima dell'ultimo restart)"
                )
            result["messages"].append(
                f"[{daemon}] solo {len(same_incarnation_series)} punti "
                f"disponibili per l'incarnazione corrente{note} — "
                f"servono almeno 3 per un trend affidabile, skip"
            )
            continue

        series = same_incarnation_series
        is_monotonic_growth = all(b >= a for a, b in zip(series, series[1:]))
        total_growth = series[-1] - series[0]
        growth_pct = (total_growth / series[0] * 100) if series[0] > 0 else 0

        restart_note = (
            f" (dall'ultimo restart del processo; "
            f"{excluded_older_incarnation} punti precedenti al restart "
            f"esclusi dal calcolo)"
            if excluded_older_incarnation > 0
            else ""
        )

        usage = _cache_usage(data, daemon)
        if is_monotonic_growth and growth_pct > 20 and usage is not None and usage < NEAR_LIMIT:
            result["messages"].append(
                f"[{daemon}] cache in crescita su {len(series)} raccolte{restart_note} "
                f"({series[0]:,} -> {series[-1]:,}) ma al {usage:.0%} di mds_cache_memory_limit: riempimento normale"
            )
        elif is_monotonic_growth and growth_pct > 20:
            result["risk"] = max(result["risk"], 70)
            result["signals"]["cache_growing"].append(str(daemon))
            result["messages"].append(
                f"[{daemon}] cache items in crescita monotona su "
                f"{len(series)} raccolte{restart_note}: "
                f"{series[0]:,} -> {series[-1]:,} ({growth_pct:+.0f}%). "
                f"Puo' essere un daemon in standby-replay che non riesce a "
                f"potare la cache (vedi MDS REPLAY LAG) o semplicemente un "
                f"carico in crescita. Uso di mds_cache_memory_limit: "
                f"{'n/d' if usage is None else format(usage, '.0%')}."
            )
            result["suggestions"].append(
                f"[{daemon}] Una crescita monotona su piu' raccolte, "
                f"indipendentemente dall'andamento del gap del journal, "
                f"e' un indicatore piu' affidabile del rischio OOM rispetto "
                f"al solo gap istantaneo."
            )
        elif not is_monotonic_growth:
            result["messages"].append(
                f"[{daemon}] cache items oscillante su {len(series)} "
                f"raccolte{restart_note} ({series[0]:,} -> {series[-1]:,}), "
                f"non crescita monotona — comportamento compatibile con un "
                f"ruolo attivo o standby normale (non standby-replay). Se "
                f"questo daemon e' invece in standby-replay, sta potando."
            )
        else:
            result["messages"].append(
                f"[{daemon}] crescita lieve ({growth_pct:+.0f}%) su "
                f"{len(series)} raccolte{restart_note}, sotto soglia di "
                f"attenzione"
            )

    result["signals"]["cache_growing"] = sorted(set(result["signals"]["cache_growing"]))
    result["risk"] = min(result["risk"], 100)
    return result
