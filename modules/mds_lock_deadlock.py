"""
modules/mds_lock_deadlock.py
-------------------------------
Rileva richieste MDS bloccate da un tempo anomalo (ore/giorni, non secondi)
in attesa di un lock — segnale di deadlock nella macchina a stati dei lock,
distinto da normale contesa transitoria.

PERCHE' QUESTO MODULO ESISTE (causa radice reale, caso Ericsson/cENM,
agosto 2026): un'indagine di piu' giorni su un crash-loop MDS aveva
inizialmente attribuito il problema al bug noto di trimming dello
standby-replay (vedi mds_replay_lag.py) e a un client bloccato
('cephquotaclient'). Un'analisi piu' approfondita con 'dump_blocked_ops'
e 'dump inode' ha rivelato la causa primaria reale: una 'rename' avviata
giorni prima era ferma in "failed to wrlock, waiting" su due directory,
con uno scatter lock (filelock/nestlock) incastrato in transizione verso
SYNC mentre un wrlock restava trattenuto. Il segmento di journal che
conteneva quella modifica non poteva mai espirare, bloccando il trim per
l'intero filesystem. Lo standby-replay in crash-loop e il client bloccato
erano FATTORI AGGRAVANTI o rumore parallelo, non la causa primaria.

IL CRITERIO DIAGNOSTICO CHIAVE, appreso da quel caso:
- 'age' della richiesta bloccata nell'ordine di ORE/GIORNI (non secondi)
  e' il primo segnale — normale contesa si risolve in secondi.
- La prova decisiva e' il 'gather_set' VUOTO sul lock in transizione
  (via 'dump inode'): se il lock aspettasse un client o un MDS replica,
  gather_set conterrebbe quel riferimento e prima o poi arriverebbe una
  risposta. Vuoto significa che non c'e' nessuno da cui possa arrivare
  qualcosa — la macchina a stati e' bloccata internamente (deadlock), non
  lenta. I lock MDS non hanno timeout proprio: restano cosi' indefinitamente
  finche' non si interviene.

Questo modulo automatizza solo il PRIMO segnale (age anomala su
dump_blocked_ops), che e' l'unico ottenibile senza conoscere gia' quali
inode ispezionare. La conferma via gather_set richiede 'dump inode' con i
numeri di inode specifici, estratti qui per comodita' dalla descrizione
dell'operazione bloccata quando possibile, ma va eseguita manualmente
(comando fornito nei suggerimenti).

AGGIORNAMENTO — RICHIESTE MULTIPLE DALLO STESSO CLIENT (caso reale,
14/08/2026): l'incrocio con session ls per il caso sopra mostrava un
client con sessione ATTIVA (state=open, requests_in_flight=2,
request_load_avg=119) — smentendo l'assunzione "processo morto da giorni,
richiesta orfana" su cui si basava la sicurezza percepita di un'eviction.
Un controllo diretto su dump_blocked_ops ha poi rivelato che quello stesso
client aveva DUE richieste bloccate con eta' molto diverse (una da ~7,75
giorni, una da ~2 giorni): il client non si era limitato a lasciare una
richiesta orfana, ma continuava a generare traffico che si accodava
dietro lo stesso lock incastrato. Questo modulo ora rileva esplicitamente
questo pattern (client con 2+ richieste bloccate, età diverse) perché è
un segnale forte che il client è vivo E sta ripetutamente colpendo lo
stesso ostacolo — utile per capire cosa fermare (il generatore, non solo
il sintomo) prima di un'eviction.

Facts-only: si attiva solo se mds_blocked_ops_by_daemon e' presente
(richiede 'ceph tell mds.<attivo> dump_blocked_ops' nel collector).
"""

import re

# Soglie in secondi. Una richiesta bloccata per pochi secondi/minuti puo'
# essere normale contesa transitoria; ore o giorni sono anomali.
AGE_WARNING_SECONDS = 300  # 5 minuti
AGE_CRITICAL_SECONDS = 3600  # 1 ora

# flag_point noti che indicano ESPLICITAMENTE attesa di un lock. USATI SOLO
# PER CLASSIFICAZIONE/MESSAGGIO, MAI COME FILTRO DI ESCLUSIONE — vedi nota
# sotto. Una lista chiusa di stringhe e' intrinsecamente fragile: un caso
# reale (14/08/2026) ha mostrato un flag_point 'joining batch getattr' con
# eta' di 2+ giorni, completamente estraneo alla lista, che sarebbe stato
# scartato silenziosamente se usato come filtro rigido — nascondendo un
# segnale reale di anomalia (qualunque cosa sia 'joining batch getattr',
# un'operazione bloccata per giorni e' comunque anomala).
LOCK_WAIT_MARKERS = [
    "failed to wrlock",
    "failed to xlock",
    "failed to rdlock",
    "failed to authpin",
    "waiting for readable",
    "waiting for writable",
]

INODE_PATTERN = re.compile(r"#(0x[0-9a-fA-F]+)")
CLIENT_ID_PATTERN = re.compile(r"^client\.(\d+)(?::|$)")


def _as_number(value, default=0):
    """Normalizza eta'/contatori che possono essere None o stringhe nei dump parziali."""
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return value
    if isinstance(value, str):
        try:
            return float(value)
        except ValueError:
            return default
    return default


def _format_duration(seconds):
    if seconds >= 86400:
        return f"{seconds / 86400:.1f} giorni"
    if seconds >= 3600:
        return f"{seconds / 3600:.1f} ore"
    if seconds >= 60:
        return f"{seconds / 60:.1f} minuti"
    return f"{seconds:.0f} secondi"


def _format_reqid(reqid):
    """Il campo reqid in dump_blocked_ops puo' essere una stringa semplice
    (es. 'client.60715765:12345') in alcune versioni/formati, oppure un
    oggetto strutturato {"entity": {"type": "client", "num": N}, "tid": T}
    in altre (struttura reale osservata su Reef 18.2.7). Normalizziamo
    entrambi in una stringa leggibile."""
    if isinstance(reqid, str):
        return reqid
    if isinstance(reqid, dict):
        entity = reqid.get("entity", {})
        if not isinstance(entity, dict):
            return str(reqid)
        etype = entity.get("type", "?")
        enum = entity.get("num", "?")
        tid = reqid.get("tid", "?")
        return f"{etype}.{enum}:{tid}"
    return str(reqid)


def _extract_client_id(type_data):
    """Estrae il client_id numerico dal reqid, per l'incrocio con
    mds_session_ls_by_daemon. Il campo 'id' di ogni sessione in
    'session ls' corrisponde a questo stesso numero.

    Gestisce sia il reqid strutturato {"entity": {...}} sia la forma
    stringa 'client.4567:89' ammessa da _format_reqid. Senza questo
    secondo caso il cross-check veniva saltato proprio quando il reqid
    era una stringa, lasciando il suggerimento di eviction senza
    verifica di sicurezza."""
    if not isinstance(type_data, dict):
        return None
    reqid = type_data.get("reqid", {})
    if isinstance(reqid, str):
        match = CLIENT_ID_PATTERN.match(reqid.strip())
        if match:
            return int(match.group(1))
        return None
    if isinstance(reqid, dict):
        entity = reqid.get("entity", {})
        if isinstance(entity, dict) and entity.get("type") == "client":
            num = entity.get("num")
            if isinstance(num, int) and not isinstance(num, bool):
                return num
            if isinstance(num, str) and num.isdigit():
                return int(num)
    return None


def _find_session(sessions, client_id):
    if not isinstance(sessions, list):
        return None
    for s in sessions:
        if isinstance(s, dict) and s.get("id") == client_id:
            return s
    return None


def _check_client_session(result, daemon, client_id, reqid, sessions_for_daemon):
    """Incrocio con session ls per un singolo client sospetto."""
    session = _find_session(sessions_for_daemon, client_id)
    if not session:
        result["messages"].append(
            f"[{daemon}] Nessuna sessione trovata per il client id "
            f"{client_id} in session ls — potrebbe essersi gia' disconnesso, "
            f"oppure e' su un daemon diverso da quello raccolto qui."
        )
        return False

    in_flight = _as_number(session.get("requests_in_flight", 0))
    load_avg = _as_number(session.get("request_load_avg", 0))
    num_caps = _as_number(session.get("num_caps", 0))
    reconnecting = session.get("reconnecting", False)
    state = session.get("state", "?")
    if not isinstance(state, str):
        state = str(state)

    looks_active = in_flight > 0 or load_avg > 5

    if looks_active:
        result["messages"].append(
            f"[{daemon}] ATTENZIONE: il client responsabile "
            f"(id {client_id}) ha sessione state='{state}', "
            f"reconnecting={reconnecting}, "
            f"requests_in_flight={in_flight}, "
            f"request_load_avg={load_avg}, caps={num_caps}. "
            f"NON è un processo morto/orfano — è attivo con "
            f"traffico recente. Un'eventuale eviction "
            f"interromperebbe lavoro legittimo in corso, non solo "
            f"la richiesta bloccata. Verificare se la richiesta "
            f"bloccata specifica (reqid {reqid}) è "
            f"davvero ancora incastrata (dump inode, sezione "
            f"successiva) prima di considerare l'eviction "
            f"'a basso impatto'."
        )
        result["suggestions"].append(
            f"[{daemon}] Il client {client_id} è vivo: "
            f"prima di qualunque eviction, confermare con il "
            f"team applicativo se le operazioni in flight su "
            f"quel client sono interrompibili."
        )
    else:
        result["messages"].append(
            f"[{daemon}] Il client responsabile (id {client_id}) ha sessione "
            f"state='{state}', requests_in_flight={in_flight}, "
            f"request_load_avg={load_avg} — coerente con un client "
            f"inattivo/idle, ma questo NON conferma da solo che sia "
            f"'orfano': verificare comunque se il reqid specifico "
            f"bloccato ({reqid}) è ancora presente prima di procedere."
        )
    return True


def analyze(data):
    result = {
        "name": "MDS LOCK DEADLOCK",
        "risk": 0,
        "messages": [],
        "suggestions": [],
    }

    blocked_ops_by_daemon = data.get("mds_blocked_ops_by_daemon", {})

    if not isinstance(blocked_ops_by_daemon, dict) or not blocked_ops_by_daemon:
        result["messages"].append(
            "Dati dump_blocked_ops non disponibili (facts-only, skip). Verificare che il collector v8.9+ sia in uso."
        )
        return result

    any_suspect = False

    for daemon, dump in sorted(blocked_ops_by_daemon.items(), key=lambda item: str(item[0])):
        if not isinstance(dump, dict):
            continue
        ops = dump.get("ops", [])
        if not isinstance(ops, list) or not ops:
            continue

        suspects = []
        for op in ops:
            if not isinstance(op, dict):
                continue
            age = _as_number(op.get("age", 0))
            raw_type_data = op.get("type_data", {})
            type_data = raw_type_data if isinstance(raw_type_data, dict) else {}
            flag_point = type_data.get("flag_point", "")
            flag_point = flag_point if isinstance(flag_point, str) else ""
            description = op.get("description", "")
            description = description if isinstance(description, str) else ""

            # CRITERIO DI INCLUSIONE: solo l'eta'. Il flag_point NON filtra
            # piu' — vedi nota su LOCK_WAIT_MARKERS. Qualunque richiesta
            # bloccata per piu' di AGE_WARNING_SECONDS e' anomala di per se',
            # a prescindere da quale testo descriva l'attesa.
            if age < AGE_WARNING_SECONDS:
                continue

            is_lock_wait = any(marker in flag_point for marker in LOCK_WAIT_MARKERS)
            inodes = INODE_PATTERN.findall(description)
            suspects.append(
                {
                    "age": age,
                    "flag_point": flag_point,
                    "description": description[:200],
                    "inodes": inodes,
                    "reqid": _format_reqid(type_data.get("reqid", "?")),
                    "client_id": _extract_client_id(type_data),
                    "is_lock_wait": is_lock_wait,
                }
            )

        if not suspects:
            continue

        any_suspect = True
        suspects.sort(key=lambda s: s["age"], reverse=True)
        worst = suspects[0]

        # Raggruppa i sospetti per client_id: piu' di una richiesta
        # bloccata dallo stesso client e' un segnale forte che il client
        # e' vivo e continua a colpire lo stesso ostacolo (non solo una
        # richiesta orfana lasciata indietro da un processo morto).
        by_client = {}
        for s in suspects:
            cid = s["client_id"]
            if cid is not None:
                by_client.setdefault(cid, []).append(s)
        repeat_offenders = {cid: reqs for cid, reqs in by_client.items() if len(reqs) > 1}

        if worst["age"] >= AGE_CRITICAL_SECONDS:
            result["risk"] = max(result["risk"], 90)
            severity_label = "CRITICO"
        else:
            result["risk"] = max(result["risk"], 50)
            severity_label = "WARNING (da confermare)"

        wait_type = "in attesa di lock" if worst["is_lock_wait"] else "bloccata (attesa anomala non standard)"
        result["messages"].append(
            f"{severity_label} [{daemon}] richiesta bloccata da "
            f"{_format_duration(worst['age'])} {wait_type} "
            f"(flag_point: '{worst['flag_point']}'). reqid: {worst['reqid']}. "
            f"{'Altre ' + str(len(suspects) - 1) + ' richieste simili bloccate.' if len(suspects) > 1 else ''}"
        )
        if worst["age"] < AGE_CRITICAL_SECONDS:
            result["messages"].append(
                f"[{daemon}] Nota: {AGE_WARNING_SECONDS}s e' solo una soglia di "
                f"screening (5 minuti), non una prova di deadlock: verificare "
                f"gather_set con 'dump inode' prima di allarmarsi."
            )
        if not worst["is_lock_wait"]:
            result["messages"].append(
                f"[{daemon}] NOTA: il flag_point '{worst['flag_point']}' non "
                f"corrisponde a un'attesa di lock nota (wrlock/xlock/rdlock/"
                f"authpin) — e' comunque anomalo per l'eta' registrata, ma "
                f"la causa potrebbe essere diversa dal deadlock nella "
                f"macchina a stati dei lock. Investigare con "
                f"'ceph tell mds.{daemon} dump_blocked_ops' per il dettaglio "
                f"completo prima di assumere la stessa causa."
            )

        for cid, reqs in repeat_offenders.items():
            ages = sorted((r["age"] for r in reqs), reverse=True)
            ages_str = ", ".join(_format_duration(age) for age in ages)
            if len(set(ages)) > 1:
                age_note = "con età diverse"
                age_inference = (
                    "Le età sono realmente diverse: e' un indizio che il client "
                    "continua a generare traffico che si accoda dietro lo stesso ostacolo."
                )
            else:
                age_note = "con età simili"
                age_inference = (
                    "Le età sono simili: non dimostrano da sole che il client stia ancora generando traffico."
                )
            result["risk"] = max(result["risk"], 85)
            result["messages"].append(
                f"[{daemon}] SEGNALE: il client {cid} ha {len(reqs)} "
                f"richieste bloccate contemporaneamente {age_note} "
                f"({ages_str}). {age_inference} "
                f"Prima di intervenire, identificare COSA genera queste "
                f"richieste (es. un job/cronjob che ritenta periodicamente "
                f"la stessa operazione) e considerare di fermare il "
                f"generatore, non solo la richiesta più vecchia — altrimenti "
                f"una nuova richiesta bloccata potrebbe ripresentarsi subito "
                f"dopo qualunque intervento."
            )

        # INCROCIO CON SESSION LS — verifica se il client e' davvero
        # orfano/morto o vivo e attivo, prima di suggerire l'eviction come
        # "a impatto zero". Lezione da caso reale: un client con sessione
        # 'open', requests_in_flight > 0 e traffico recente NON e' un
        # processo morto, anche se UNA sua richiesta specifica e' bloccata
        # da giorni — l'eviction in quel caso interromperebbe lavoro
        # legittimo in corso, non solo la richiesta orfana. Il controllo
        # viene esteso a tutti i repeat_offenders, non solo alla richiesta
        # piu' vecchia.
        sessions_map = data.get("mds_session_ls_by_daemon", {})
        sessions_for_daemon = sessions_map.get(daemon, []) if isinstance(sessions_map, dict) else []
        if not isinstance(sessions_for_daemon, list):
            sessions_for_daemon = []

        client_candidates = []
        seen_clients = set()
        for suspect in [worst] + [s for reqs in repeat_offenders.values() for s in reqs]:
            cid = suspect["client_id"]
            if cid is not None and cid not in seen_clients:
                seen_clients.add(cid)
                client_candidates.append(suspect)

        if not client_candidates:
            result["messages"].append(
                f"[{daemon}] Nessun client id estratto dal reqid "
                f"'{worst['reqid']}': incrocio con session ls non effettuato."
            )
        for suspect in client_candidates:
            _check_client_session(result, daemon, suspect["client_id"], suspect["reqid"], sessions_for_daemon)

        if worst["inodes"]:
            inode_list = ", ".join(worst["inodes"])
            result["suggestions"].append(
                f"[{daemon}] Un'attesa superiore a {AGE_WARNING_SECONDS}s su un "
                f"lock e' anomala (la contesa normale si risolve in secondi). "
                f"CONFERMA (non presumere): verificare se e' un deadlock reale "
                f"ispezionando gli inode coinvolti ({inode_list}):\n"
                f"    ceph tell mds.{daemon} dump inode <inode> | jq "
                f"'{{state: .filelock.state, wrlocks: .filelock.num_wrlocks, "
                f"gather: .filelock.gather_set}}'\n"
                f"Se 'gather_set' e' VUOTO mentre il lock e' in uno stato di "
                f"transizione (es. 'lock->sync', 'excl->sync') con wrlock "
                f"attivo, e' un deadlock interno — nessuno sta per rispondere, "
                f"il lock non e' bloccato da un client/MDS lento, e non si "
                f"risolvera' da solo con l'attesa."
            )
        else:
            result["suggestions"].append(
                f"[{daemon}] Impossibile estrarre automaticamente gli inode "
                f"coinvolti dalla descrizione. Eseguire manualmente: "
                f"ceph tell mds.{daemon} dump_blocked_ops per il dettaglio completo."
            )

        result["suggestions"].append(
            f"[{daemon}] NON riavviare l'MDS attivo per tentare di sbloccare "
            f"la situazione: se il filesystem ha un journal molto arretrato "
            f"(vedi MDS_TRIM/MDS REPLAY LAG), un failover puo' lasciare "
            f"CephFS indisponibile per il tempo necessario al replay completo. "
            f"Solo se il deadlock e' confermato E il client responsabile e' "
            f"stato identificato con certezza (e NON risulta attivo in "
            f"session ls), valutare l'eviction mirata di quella sessione: "
            f"non per tentativi, non su client con traffico in flight, e non "
            f"in sostituzione della conferma via dump inode."
        )

    if not any_suspect:
        result["messages"].append("Nessuna richiesta bloccata anomala rilevata su dump_blocked_ops")

    result["risk"] = min(result["risk"], 100)
    return result
