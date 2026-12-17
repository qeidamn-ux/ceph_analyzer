"""
modules/mds_session_anomaly.py
---------------------------------
Rileva sessioni client MDS multiple per la stessa coppia (entity_id, root)
— pattern che puo' indicare un client di sistema (es. il quota-tracking
del modulo mgr 'volumes', entity 'cephquotaclient') che non riusa o non
chiude correttamente handle libcephfs precedenti, accumulando sessioni
fantasma nel tempo.

CONTESTO (indagine reale, agosto 2026): durante un'indagine su un
crash-loop OOMKilled di un MDS standby-replay, sono state trovate fino
a 6 sessioni distinte con entity_id 'cephquotaclient' sullo stesso path
di subvolume, con caps complessive nell'ordine delle centinaia di
migliaia contro poche migliaia per la stragrande maggioranza delle altre
sessioni nello stesso cluster. Riferimento: tracker.ceph.com/issues/51271
(mgr/volumes: uso di handle libcephfs dedicati per le chiamate API sui
subvolume, motivato proprio da problemi di efficienza cache del plugin).

IMPORTANTE — LEZIONE DA NON RIPETERE: nella stessa indagine, un
campionamento ravvicinato nel tempo (pochi minuti) delle caps di queste
sessioni ha mostrato oscillazioni che NON correlavano in modo affidabile
con l'andamento del gap del journal MDS. Questo modulo segnala quindi il
pattern come un'AREA DI ATTENZIONE, non come causa dimostrata di un
eventuale crash-loop MDS — la causalita' va verificata con serie
temporali piu' lunghe (vedi mds_cache_trend.py) prima di attribuire un
OOM a questo pattern specifico.

Facts-only: si attiva solo se mds_session_ls_by_daemon e' presente
(richiede 'ceph tell mds.<attivo> session ls' nel collector).
"""

from collections import defaultdict

CAPS_THRESHOLD = 10000
MIN_DUPLICATE_SESSIONS = 2


def _num_caps(value):
    """Normalizza num_caps: None/stringhe non devono far crashare il modulo."""
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return value
    if isinstance(value, str):
        try:
            return float(value)
        except ValueError:
            return 0
    return 0


def analyze(data):
    result = {
        "name": "MDS SESSION ANOMALY",
        "risk": 0,
        "messages": [],
        "suggestions": [],
    }

    sessions_by_daemon = data.get("mds_session_ls_by_daemon", {})

    if not isinstance(sessions_by_daemon, dict) or not sessions_by_daemon:
        result["messages"].append(
            "Dati session ls MDS non disponibili (facts-only, skip). "
            "Richiede 'ceph tell mds.<attivo> session ls' nel collector."
        )
        return result

    any_anomaly = False

    for daemon, sessions in sorted(sessions_by_daemon.items(), key=lambda item: str(item[0])):
        if not isinstance(sessions, list):
            continue

        by_entity_root = defaultdict(list)
        malformed = 0
        for s in sessions:
            if not isinstance(s, dict):
                malformed += 1
                continue
            meta = s.get("client_metadata", {})
            if not isinstance(meta, dict):
                malformed += 1
                continue
            entity = meta.get("entity_id", "")
            root = meta.get("root", "")
            if not entity or not root:
                continue
            # client_metadata puo' mancare o essere in un formato diverso:
            # in quel caso la sessione non e' silenziosamente "sana", viene
            # segnalata come non analizzabile. num_caps=None conta come 0.
            by_entity_root[(str(entity), str(root))].append(_num_caps(s.get("num_caps", 0)))

        if malformed:
            result["messages"].append(
                f"[{daemon}] {malformed} sessioni in formato non valido o senza "
                f"'client_metadata' utilizzabile: non considerate nell'analisi "
                f"duplicate (non interpretare come assenza di anomalie)."
            )

        for (entity, root), caps_list in sorted(by_entity_root.items()):
            total_caps = sum(caps_list)
            if len(caps_list) >= MIN_DUPLICATE_SESSIONS and total_caps > CAPS_THRESHOLD:
                any_anomaly = True
                result["risk"] = max(result["risk"], 35)
                result["messages"].append(
                    f"[{daemon}] {len(caps_list)} sessioni distinte per "
                    f"entity='{entity}' sullo stesso root ({root}), "
                    f"somma caps={total_caps:,.0f} (max singola sessione: "
                    f"{max(caps_list):,.0f})"
                )
                result["suggestions"].append(
                    f"[{daemon}][{entity}] Area di attenzione, NON causa "
                    f"dimostrata di eventuali problemi di memoria MDS senza "
                    f"ulteriore verifica con serie temporale (vedi modulo "
                    f"MDS CACHE TREND). Se entity='cephquotaclient': "
                    f"pattern noto legato al modulo mgr 'volumes' "
                    f"(tracker.ceph.com/issues/51271). Prima di qualunque "
                    f"eviction, verificare 'requests_in_flight' e "
                    f"'num_completed_requests' per escludere sessioni attive."
                )

    if not any_anomaly:
        result["messages"].append("Nessuna sessione duplicata anomala rilevata tra le sessioni analizzabili")

    result["risk"] = min(result["risk"], 100)
    return result
