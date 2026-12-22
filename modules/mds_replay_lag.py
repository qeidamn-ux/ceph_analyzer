"""
modules/mds_replay_lag.py
---------------------------
Rileva accumulo di cache non potata su daemon MDS in standby-replay,
confrontando lo stato del journal (wrpos/rdpos/expos, da 'perf dump')
con lo stato della cache stessa nel tempo.

CASO REALE (cluster rook-ceph, agosto 2026, Ceph 18.2.7 Reef — vedi anche
tracker.ceph.com/issues/48673): un MDS in standby-replay non riusciva a
potare la propria cache durante il replay. In
MDCache::standby_trim_segment() l'inode di linkage di una dentry non veniva
invalidato prima di trim_lru(), quindi la dentry restava "viva". Su quel
cluster alzare mds_log_max_events / mds_log_max_segments o ridurre
mds_cache_memory_limit non risolveva.
LIMITE DI QUESTA OSSERVAZIONE: vale per quel caso, non per ogni versione. In
prova su Squid 19.2.3 lo standby-replay ha potato parte della cache (da circa
557.000 a 442.000 elementi) pur restando sopra mds_cache_memory_limit.

LEZIONE CRITICA SULL'INTERPRETAZIONE DEI DATI (da non ripetere):
Il gap del journal (wrpos - rdpos) puo' scendere anche mentre la cache
continua a crescere in modo monotono — sono due metriche indipendenti.
Il gap misura la velocita' relativa tra scrittura e lettura del journal
e puo' oscillare in entrambe le direzioni; la cache di uno standby-replay
puo' continuare a crescere per il motivo sopra.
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

from ._common import mds_roles, mds_trim_backlog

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
    "Possibile causa nota: su Reef 18.2.7 un MDS in standby-replay non "
    "riusciva a potare la cache durante il replay (tracker.ceph.com/issues/48673) "
    "e cambiare mds_cache_memory_limit o mds_log_max_segments non bastava. Su "
    "altre versioni il comportamento puo' essere diverso: verificare il trend "
    "con il modulo MDS CACHE TREND."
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
    roles = mds_roles(data)
    backlog = mds_trim_backlog(data)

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
        role = roles.get(str(mds_name))

        if wrpos == 0:
            continue

        gap_gib = max(0, (wrpos - rdpos)) / GIB
        window_gib = max(0, (wrpos - expos)) / GIB

        # Il ruolo viene da 'fs dump'. Solo se manca si ripiega su evtrm=0,
        # che e' compatibile con uno standby-replay ma non lo dimostra: anche
        # un MDS attivo appena partito non ha ancora potato nulla.
        possible_standby_replay = role == "standby-replay" or (role is None and evtrm == 0)

        if possible_standby_replay and gap_gib > 5:
            any_finding = True
            # Il ruolo non e' confermato dai dati qui disponibili: il
            # segnale resta un'area di attenzione, non una diagnosi che
            # giustifichi cambiamenti alla configurazione HA.
            result["risk"] = max(result["risk"], 50)
            certainty = "standby-replay" if role else "possibile standby-replay (RUOLO NON CONFERMATO, evtrm=0)"
            result["messages"].append(
                f"[{mds_name}] {certainty}: gap journal {gap_gib:.1f} GiB, "
                f"finestra non scaduta {window_gib:.1f} GiB. Il daemon legge il "
                f"journal molto dietro all'attivo: un failover sarebbe lento."
            )
            if not role:
                result["suggestions"].append(
                    f"[{mds_name}] Confermare il ruolo con 'ceph fs status' prima di qualsiasi azione."
                )
            result["suggestions"].append(f"[{mds_name}] {KNOWN_BUG_NOTE}")
            result["suggestions"].append(
                f"[{mds_name}] NON disattivare lo standby-replay/activeStandby "
                f"solo per questo segnale: si riduce l'HA. Verificare prima il "
                f"modulo MDS LOCK DEADLOCK per cause diverse dal trim."
            )
            result["suggestions"].append(
                f"[{mds_name}] NON affidarsi al solo gap del journal per "
                f"giudicare se il rischio sta calando: puo' scendere per "
                f"variazioni temporanee nel rapporto scrittura/lettura "
                f"mentre la cache continua comunque a crescere. Verificare "
                f"il trend reale con il modulo MDS CACHE TREND (richiede "
                f"storico multi-snapshot)."
            )

        if str(mds_name) in backlog and role != "standby-replay":
            any_finding = True
            segments, threshold = backlog[str(mds_name)]
            result["risk"] = max(result["risk"], 50 if segments > threshold * 2 else 30)
            result["messages"].append(
                f"[{mds_name}] trim del journal in ritardo: {segments} segmenti, "
                f"soglia di MDS_TRIM {threshold} (mds_log_max_segments x mds_log_warn_factor)"
            )
            result["suggestions"].append(
                f"[{mds_name}] Verificare la latenza del pool metadati e le "
                f"richieste bloccate; se ce ne sono, dare priorita' al modulo "
                f"MDS LOCK DEADLOCK."
            )

    if not any_finding:
        result["messages"].append("Nessun accumulo anomalo rilevato nei journal MDS analizzati")

    result["risk"] = min(result["risk"], 100)
    return result
