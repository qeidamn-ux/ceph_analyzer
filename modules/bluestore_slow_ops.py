"""
modules/bluestore_slow_ops.py
-------------------------------
Analisi automatica di BLUESTORE_SLOW_OP_ALERT.

Quando ceph segnala HEALTH_WARN BLUESTORE_SLOW_OP_ALERT, il modulo:
1. Estrae dal detail dell'health check quali OSD sono coinvolti
   (regex su "osd.N" nel summary/detail).
2. Incrocia con osd_perf.json (ceph osd perf, gia' raccolto dal
   collector) per leggere commit_latency_ms / apply_latency_ms
   proprio di quegli OSD.
3. Confronta la latenza dell'OSD flaggato con la MEDIANA di tutti
   gli altri OSD del cluster, per distinguere:
   - un problema isolato (singolo disco in degrado, outlier netto
     rispetto al resto del cluster)
   - un problema sistemico (storage/rete condivisi, piu' OSD con
     latenza elevata contemporaneamente)
   - un evento transitorio (l'alert e' stato generato ma al momento
     della raccolta dati la latenza di quell'OSD e' tornata normale)

Facts-only: si attiva solo se health_detail.json contiene il check
BLUESTORE_SLOW_OP_ALERT. Se osd_perf.json manca, il modulo segnala
comunque l'alert ma non inventa latenze: indica i comandi manuali.

NOTA — cosa NON e' automatizzato qui, e perche': fragmentation_micros
(ceph tell osd.N bluestore allocator score block) e lo stato SMART del
disco fisico (smartctl) non sono raccolti dal collector perche'
costosi da eseguire per-OSD ad ogni raccolta su cluster con molti OSD.
Il modulo li elenca sempre come passo manuale successivo quando trova
un OSD con latenza anomala, invece di fingere di averli verificati.
"""

import re
import statistics

from ._common import latency_limits, osd_classes

OSD_ID_PATTERN = re.compile(r"osd\.(\d+)")
LATENCY_CRITICAL_FACTOR = 5  # oltre 5 volte la soglia critica della classe
OUTLIER_FACTOR = 3  # quante volte la mediana per considerarlo un outlier netto


def _as_ms(value):
    """Converte una latenza in un numero, senza crashare su None/stringhe."""
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    return None


def _detail_message(entry):
    """Messaggio di una voce di detail, compatibile con stringhe/dict."""
    if isinstance(entry, str):
        return entry
    if isinstance(entry, dict):
        message = entry.get("message", "")
        return message if isinstance(message, str) else ""
    return ""


def analyze(data):
    result = {
        "name": "BLUESTORE SLOW OPS",
        "risk": 0,
        "messages": [],
        "suggestions": [],
        "signals": {"alert_osds": [], "outlier_osds": []},
    }

    health_detail_raw = data.get("health_detail", {})
    health_detail = health_detail_raw if isinstance(health_detail_raw, dict) else {}
    checks_raw = health_detail.get("checks", {})
    checks = checks_raw if isinstance(checks_raw, dict) else {}
    alert_raw = checks.get("BLUESTORE_SLOW_OP_ALERT")
    alert = alert_raw if isinstance(alert_raw, dict) else {}

    if not alert:
        result["messages"].append("Nessun BLUESTORE_SLOW_OP_ALERT attivo")
        return result

    summary_raw = alert.get("summary", {})
    summary = summary_raw if isinstance(summary_raw, dict) else {}
    summary_msg = summary.get("message", "")
    if not isinstance(summary_msg, str):
        summary_msg = ""
    detail_list = alert.get("detail", []) if isinstance(alert.get("detail"), list) else []
    detail_text = summary_msg + " " + " ".join(_detail_message(d) for d in detail_list)

    flagged_osds = sorted(set(int(m) for m in OSD_ID_PATTERN.findall(detail_text)))

    # NOTA: il rischio NON e' fissato qui a un valore di base. L'alert di
    # Ceph da solo dice solo "e' successo", non "sta ancora succedendo" —
    # il rischio reale viene deciso sotto, dopo aver incrociato osd_perf
    # (outlier attivo vs evento transitorio gia' rientrato). Impostare un
    # floor fisso qui duplicherebbe il rischio gia' assegnato da health.py
    # allo stesso check, gonfiando lo score artificialmente.
    result["risk"] = 0
    result["messages"].append(f"HEALTH_WARN BLUESTORE_SLOW_OP_ALERT: {summary_msg or 'slow operation(s) in BlueStore'}")

    # NOTA: la struttura reale e' osd_perf -> osdstats -> osd_perf_infos
    # (confermato dal modulo perf.py, che legge correttamente da qui).
    osd_perf_raw = data.get("osd_perf", {})
    osd_perf = osd_perf_raw if isinstance(osd_perf_raw, dict) else {}
    osdstats_raw = osd_perf.get("osdstats", {})
    osdstats = osdstats_raw if isinstance(osdstats_raw, dict) else {}
    perf_infos_raw = osdstats.get("osd_perf_infos", [])
    perf_infos = perf_infos_raw if isinstance(perf_infos_raw, list) else []

    if not perf_infos:
        # Senza osd_perf non possiamo escludere un problema in corso:
        # manteniamo un rischio moderato (coerente con quello che health.py
        # avrebbe assegnato comunque) finche' non si verifica a mano.
        result["risk"] = 50
        result["messages"].append(
            "osd_perf.json non disponibile: impossibile incrociare le latenze "
            "per capire se e' un disco isolato o un problema piu' ampio."
        )
        result["suggestions"].append("Verificare manualmente: ceph osd perf")
        result["signals"]["alert_osds"] = [str(osd_id) for osd_id in flagged_osds]
        for osd_id in flagged_osds:
            result["suggestions"].append(
                f"osd.{osd_id} indicato nell'alert — ceph tell osd.{osd_id} perf dump bluestore"
            )
        result["risk"] = min(result["risk"], 100)
        return result

    classes = osd_classes(data)

    def limit(osd_id):
        return latency_limits(classes.get(str(osd_id)))[1]

    lat_by_osd = {}
    for entry in perf_infos:
        if not isinstance(entry, dict):
            continue
        osd_id = entry.get("id")
        if not isinstance(osd_id, int) or isinstance(osd_id, bool):
            continue
        stats_raw = entry.get("perf_stats", {})
        stats = stats_raw if isinstance(stats_raw, dict) else {}
        commit_ms = _as_ms(stats.get("commit_latency_ms", 0))
        apply_ms = _as_ms(stats.get("apply_latency_ms", 0))
        if commit_ms is None or apply_ms is None:
            continue
        lat_by_osd[osd_id] = {"commit_ms": commit_ms, "apply_ms": apply_ms}

    all_commit = [v["commit_ms"] for v in lat_by_osd.values()]
    all_apply = [v["apply_ms"] for v in lat_by_osd.values()]
    median_commit = statistics.median(all_commit) if all_commit else 0
    median_apply = statistics.median(all_apply) if all_apply else 0

    # Se l'alert non nomina esplicitamente l'OSD (dipende dalla versione
    # ceph), individuiamo i sospetti per soglia sui dati osd_perf.
    if not flagged_osds:
        flagged_osds = sorted(
            osd_id for osd_id, v in lat_by_osd.items() if max(v["commit_ms"], v["apply_ms"]) > limit(osd_id)
        )
        if flagged_osds:
            result["messages"].append(
                "L'alert non specifica l'OSD esplicitamente nel detail: "
                "individuati per soglia di latenza della classe su ceph osd perf"
            )
        else:
            # A3: un alert attivo non puo' finire a risk 0 senza azioni.
            result["risk"] = 15
            result["messages"].append(
                "L'alert non specifica l'OSD e nessun OSD supera le soglie "
                "attuali su ceph osd perf: impossibile identificare un disco "
                "specifico da questo singolo campione"
            )
            result["suggestions"].append(
                "Ripetere 'ceph osd perf' a distanza di minuti e verificare "
                "'ceph health detail' per vedere se BLUESTORE_SLOW_OP_ALERT persiste"
            )

    outlier_osds = []
    for osd_id in flagged_osds:
        v = lat_by_osd.get(osd_id)
        if v is None:
            result["risk"] = max(result["risk"], 15)
            result["messages"].append(
                f"osd.{osd_id}: nominato nell'alert ma assente da osd_perf.json "
                f"(possibile osd down/out tra la generazione dell'alert e la raccolta dati)"
            )
            result["suggestions"].append(f"Verificare stato corrente: ceph osd tree | grep 'osd.{osd_id}'")
            continue

        commit_ms, apply_ms = v["commit_ms"], v["apply_ms"]
        margin = limit(osd_id)
        is_outlier = max(commit_ms, apply_ms) > margin

        if is_outlier:
            # M1: la mediana puo' essere 0: in quel caso un confronto
            # puramente moltiplicativo classificherebbe come outlier anche
            # una latenza di 1ms. Serve anche un margine assoluto.
            is_netto = (commit_ms > median_commit * OUTLIER_FACTOR and commit_ms >= median_commit + margin) or (
                apply_ms > median_apply * OUTLIER_FACTOR and apply_ms >= median_apply + margin
            )
            severity = 90 if max(commit_ms, apply_ms) > margin * LATENCY_CRITICAL_FACTOR else 70
            result["risk"] = max(result["risk"], severity)

            if is_netto:
                outlier_osds.append(str(osd_id))
            qualifica = (
                "OUTLIER ISOLATO rispetto al resto del cluster (probabile disco specifico in degrado)"
                if is_netto
                else "sopra soglia ma vicino ad altri OSD — possibile problema piu' ampio "
                "(storage/rete condivisi), non solo di un singolo disco"
            )
            result["messages"].append(
                f"osd.{osd_id}: commit={commit_ms:g}ms / apply={apply_ms:g}ms "
                f"(mediana cluster: commit={median_commit:g}ms / apply={median_apply:g}ms) "
                f"— {qualifica}"
            )
            result["suggestions"].append(
                f"osd.{osd_id}: verificare SMART del disco fisico (smartctl -a), "
                f"frammentazione BlueStore (ceph tell osd.{osd_id} bluestore "
                f"allocator score block) e log recenti "
                f"(ceph log last 200 | grep 'osd.{osd_id}')"
            )
            if not is_netto:
                result["suggestions"].append(
                    f"osd.{osd_id}: dato che non e' un outlier netto, controllare "
                    f"anche se altri OSD sullo stesso host/nodo K8s mostrano latenze "
                    f"elevate in contemporanea (problema di nodo/storage condiviso "
                    f"piuttosto che di un singolo disco)"
                )
        else:
            # IMPORTANTE: commit_latency_ms/apply_latency_ms da 'ceph osd perf'
            # sono una media mobile su una finestra recente, un singolo
            # campione preso ORA. Questo NON dimostra che l'evento che ha
            # generato BLUESTORE_SLOW_OP_ALERT sia transitorio o rientrato:
            # dimostra solo che in questo istante la latenza media non e'
            # elevata. L'alert e' generato da un conteggio/soglia a livello
            # di singole operazioni BlueStore, una metrica diversa e non
            # necessariamente correlata 1:1 con la media corrente. Senza una
            # serie temporale (piu' campioni nel tempo) non si puo' escludere
            # un pattern intermittente. Il modulo riporta quindi solo il
            # fatto osservabile, non una diagnosi di causa risolta.
            result["risk"] = max(result["risk"], 15)
            result["messages"].append(
                f"osd.{osd_id}: latenza ATTUALE nella norma al momento di questa "
                f"raccolta (commit={commit_ms:g}ms / apply={apply_ms:g}ms) — questo "
                f"NON dimostra che l'evento che ha generato l'alert sia concluso: "
                f"e' un singolo campione istantaneo, non una serie temporale, e "
                f"l'alert si basa su una metrica diversa (conteggio operazioni "
                f"lente) non necessariamente visibile nella media corrente"
            )
            result["suggestions"].append(
                f"osd.{osd_id}: nessuna latenza elevata in questo campione, ma "
                f"serve una serie temporale per concludere se e' un evento isolato "
                f"o un pattern intermittente — ripetere 'ceph osd perf' a distanza "
                f"di minuti, o confrontare piu' raccolte con history_analyzer "
                f"--incident"
            )
            result["suggestions"].append(
                f"osd.{osd_id}: verificare se il check BLUESTORE_SLOW_OP_ALERT e' "
                f"ancora presente in 'ceph health detail' alla prossima raccolta — "
                f"se persiste nonostante latenza media normale, e' un segnale che "
                f"il conteggio di operazioni lente non si e' azzerato (richiede "
                f"tipicamente che l'OSD smetta di generarne per un periodo, non "
                f"solo che la media torni bassa)"
            )

    result["signals"]["alert_osds"] = sorted({str(osd_id) for osd_id in flagged_osds}, key=int)
    result["signals"]["outlier_osds"] = outlier_osds
    result["risk"] = min(result["risk"], 100)
    return result
