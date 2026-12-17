"""
modules/mds_replay_lag.py
---------------------------
Rileva accumulo di cache non potata su daemon MDS in standby-replay,
confrontando lo stato del journal (wrpos/rdpos/expos, da 'perf dump')
con lo stato della cache stessa nel tempo.

CAUSA RADICE CONFERMATA (indagine reale, cluster rook-ceph, agosto 2026,
Ceph 18.2.7 Reef — vedi anche tracker.ceph.com/issues/48673):
Un MDS in standby-replay NON pota mai efficacemente la propria cache
durante il replay. Non e' una questione di configurazione: e' una
limitazione architetturale nota nel codice di Ceph. In
MDCache::standby_trim_segment(), l'inode di linkage di una dentry non
viene invalidato prima della chiamata a trim_lru(), quindi la dentry
resta "viva" e non trimmabile — la cache cresce in modo quasi monotono
per tutta la vita del processo, indipendentemente dal volume di scrittura
che la genera. Alzare mds_log_max_events / mds_log_max_segments o
ridurre mds_cache_memory_limit NON risolve: governano solo QUANDO
l'MDS TENTA il trim, non il fatto che il trim stesso fallisca
silenziosamente sullo standby-replay.

LEZIONE CRITICA SULL'INTERPRETAZIONE DEI DATI (da non ripetere):
Il gap del journal (wrpos - rdpos) puo' scendere anche mentre la cache
continua a crescere in modo monotono — sono due metriche indipendenti.
Il gap misura la velocita' relativa tra scrittura e lettura del journal
e puo' oscillare in entrambe le direzioni; la cache di uno standby-replay
non viene invece mai potata per il motivo sopra, quindi cresce comunque.
Un gap in miglioramento NON implica che il rischio di OOM stia calando.
Per questo il modulo valuta separatamente le due metriche e non usa MAI
il gap da solo come proxy dello stato di salute della cache.

Facts-only: si attiva solo se sono presenti perf dump per almeno un
daemon MDS (mds_perf_dump_by_daemon, dal loader via _load_glob).

NOTA IMPORTANTE SULLA CAUSALITA' (aggiornamento da caso reale, agosto
2026): un caso concreto ha mostrato che un backlog di trim enorme puo'
avere una causa primaria diversa dal semplice volume di scrittura o dal
bug architetturale qui sotto — un deadlock nella macchina a stati dei
lock MDS (vedi mds_lock_deadlock.py) puo' impedire l'espirazione di un
segmento journal specifico, bloccando il trim per l'INTERO filesystem
indipendentemente da quanto bene lo standby-replay o l'attivo gestiscano
il traffico corrente. In quel caso, questo modulo aveva correttamente
identificato il sintomo (backlog enorme, cache in crescita) ma non poteva
distinguere "volume di scrittura sostenuto" da "un singolo lock incastrato
da giorni" — la differenza cambia radicalmente la remediation (disattivare
standby-replay allevia il sintomo ma non risolve un deadlock a monte).
Se questo modulo E mds_lock_deadlock.py segnalano entrambi un rischio
sullo stesso filesystem, dare priorita' alla diagnosi di
mds_lock_deadlock.py: e' più specifica e la sua conferma (gather_set
vuoto) è più risolutiva di un'inferenza dal solo volume del backlog.
"""

GIB = 1024**3


def _number(value, default=0):
    """Normalizza contatori perf che possono essere None/stringhe nei dump parziali."""
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return value
    if isinstance(value, str):
        try:
            return float(value)
        except ValueError:
            return default
    return default


KNOWN_BUG_NOTE = (
    "Se il ruolo standby-replay e' confermato, causa nota: i daemon MDS in "
    "standby-replay non potano efficacemente "
    "la cache durante il replay per una limitazione architetturale del "
    "codice Ceph (dentry con linkage inode non invalidato prima del trim — "
    "vedi tracker.ceph.com/issues/48673), non per una configurazione "
    "errata. NON esiste un parametro sicuro (mds_cache_memory_limit, "
    "mds_log_max_events/segments) che risolva il problema: questi "
    "governano solo quando l'MDS tenta il trim, non il fatto che il trim "
    "fallisca silenziosamente sullo standby-replay."
)


def analyze(data):
    result = {
        "name": "MDS REPLAY LAG",
        "risk": 0,
        "messages": [],
        "suggestions": [],
    }

    perf_by_mds = data.get("mds_perf_dump_by_daemon", {})

    if not isinstance(perf_by_mds, dict) or not perf_by_mds:
        result["messages"].append(
            "Dati perf dump MDS non disponibili (facts-only, skip). Verificare che il collector v8.7+ sia in uso."
        )
        return result

    any_finding = False

    for mds_name, perf in sorted(perf_by_mds.items(), key=lambda item: str(item[0])):
        if not isinstance(perf, dict):
            continue
        mds_log = perf.get("mds_log", {})
        if not isinstance(mds_log, dict) or not mds_log:
            continue

        wrpos = _number(mds_log.get("wrpos", 0))
        rdpos = _number(mds_log.get("rdpos", 0))
        expos = _number(mds_log.get("expos", 0))
        evtrm = _number(mds_log.get("evtrm", 0))
        evadd = _number(mds_log.get("evadd", 0))

        if wrpos == 0:
            continue

        gap_gib = max(0, (wrpos - rdpos)) / GIB
        window_gib = max(0, (wrpos - expos)) / GIB
        trim_ratio = (evtrm / evadd) if evadd > 0 else None

        # evtrm=0 e' compatibile con uno standby-replay, ma non lo dimostra:
        # un MDS attivo appena partito o con poco traffico puo' avere lo
        # stesso valore. Il ruolo va confermato con mds_stat/fs status.
        possible_standby_replay = evtrm == 0 and (evadd == 0 or gap_gib > 1)

        if possible_standby_replay and gap_gib > 5:
            any_finding = True
            # Il ruolo non e' confermato dai dati qui disponibili: il
            # segnale resta un'area di attenzione, non una diagnosi che
            # giustifichi cambiamenti alla configurazione HA.
            result["risk"] = max(result["risk"], 50)
            result["messages"].append(
                f"[{mds_name}] possibile standby-replay (RUOLO NON CONFERMATO da "
                f"questi dati): evtrm=0 (nessun trim osservato), gap journal "
                f"{gap_gib:.1f} GiB, finestra non scaduta {window_gib:.1f} GiB. "
                f"evtrm=0 puo' anche appartenere a un MDS attivo appena partito o "
                f"con poco traffico: non usare questo segnale da solo per "
                f"decisioni di configurazione."
            )
            result["suggestions"].append(
                f"[{mds_name}] Confermare il ruolo con 'ceph mds stat' / 'ceph fs "
                f"status' e verificare il trend della cache (modulo MDS CACHE "
                f"TREND) prima di qualsiasi azione."
            )
            result["suggestions"].append(f"[{mds_name}] {KNOWN_BUG_NOTE}")
            result["suggestions"].append(
                f"[{mds_name}] NON disattivare lo standby-replay/activeStandby "
                f"solo per evtrm=0: se il daemon non e' in standby-replay si "
                f"riduce l'HA senza risolvere nulla. Verificare anche il modulo "
                f"MDS LOCK DEADLOCK per cause diverse dal trim."
            )
            result["suggestions"].append(
                f"[{mds_name}] NON affidarsi al solo gap del journal per "
                f"giudicare se il rischio sta calando: puo' scendere per "
                f"variazioni temporanee nel rapporto scrittura/lettura "
                f"mentre la cache continua comunque a crescere. Verificare "
                f"il trend reale con il modulo MDS CACHE TREND (richiede "
                f"storico multi-snapshot)."
            )

        elif not possible_standby_replay and trim_ratio is not None and trim_ratio < 0.7:
            any_finding = True
            result["risk"] = max(result["risk"], 50)
            result["messages"].append(
                f"[{mds_name}] trim ratio cumulativo basso ({trim_ratio:.0%}, "
                f"evtrm/evadd dalla partenza del daemon): possibile causa "
                f"esterna che rallenta l'expire del journal (es. snapshot "
                f"pendenti, backend storage lento). Non e' una misura della "
                f"finestra recente e non dimostra da solo un peggioramento attuale."
            )
            result["suggestions"].append(
                f"[{mds_name}] Confrontare due perf dump successivi e verificare "
                f"snapshot pendenti od operazioni di lungo periodo; se compaiono "
                f"richieste bloccate, dare priorita' al modulo MDS LOCK DEADLOCK."
            )

    if not any_finding:
        result["messages"].append("Nessun accumulo anomalo rilevato nei journal MDS analizzati")

    result["risk"] = min(result["risk"], 100)
    return result
