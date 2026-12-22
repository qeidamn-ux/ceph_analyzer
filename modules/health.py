import re

from ._common import as_dict, as_list, data_hosts, is_rook, known_hosts


def _get_summary(details):
    """Estrae il messaggio di un check in modo difensivo (B1)."""
    if not isinstance(details, dict):
        return "Nessun dettaglio"
    summary = details.get("summary", {})
    if not isinstance(summary, dict):
        return "Nessun dettaglio"
    message = summary.get("message", "Nessun dettaglio")
    return message if isinstance(message, str) else "Nessun dettaglio"


# Flag impostati di proposito in manutenzione (es. aggiungi_nodo.sh mette
# norebalance durante l'aggiunta dei dischi): segnalati, ma con peso basso.
MAINTENANCE_FLAGS = {"noout", "norebalance", "nobackfill", "norecover", "noscrub", "nodeep-scrub"}
MAINTENANCE_RISK = 10
# Peso dei check piu' comuni. Prima ogni WARN valeva 50 e ogni ERR 100: uno
# scrub in ritardo pesava quanto un pool quasi pieno. Un check non elencato
# mantiene il peso predefinito della sua severita' (WARN 50, ERR 100).
CHECK_WEIGHTS = {
    # dati a rischio o I/O fermo
    "PG_AVAILABILITY": 80,
    "OBJECT_UNFOUND": 100,
    "PG_DAMAGED": 70,
    "OSD_SCRUB_ERRORS": 70,
    "OSD_TOO_MANY_REPAIRS": 40,
    "PG_DEGRADED": 30,
    "OSD_DOWN": 40,
    "OSD_HOST_DOWN": 40,
    "OBJECT_MISPLACED": 5,
    "POOL_NO_REDUNDANCY": 40,
    # spazio
    "OSD_BACKFILLFULL": 60,
    "PG_BACKFILL_FULL": 60,
    "OSD_NEARFULL": 40,
    "POOL_NEARFULL": 40,
    "POOL_BACKFILLFULL": 60,
    # prestazioni
    "SLOW_OPS": 40,
    "BLUEFS_SPILLOVER": 20,
    "LARGE_OMAP_OBJECTS": 20,
    "DEVICE_HEALTH": 40,
    # MON, MGR, demoni
    "MON_DOWN": 40,
    "MON_CLOCK_SKEW": 30,
    "MON_DISK_LOW": 30,
    "MGR_DOWN": 60,
    "MGR_MODULE_ERROR": 40,
    "MGR_MODULE_DEPENDENCY": 20,
    "RECENT_CRASH": 20,
    "RECENT_MGR_MODULE_CRASH": 15,
    "DAEMON_OLD_VERSION": 20,
    # CephFS
    "FS_DEGRADED": 60,
    "MDS_SLOW_REQUEST": 40,
    "MDS_SLOW_METADATA_IO": 40,
    "MDS_TRIM": 30,
    "MDS_CACHE_OVERSIZED": 30,
    "MDS_CLIENT_LATE_RELEASE": 20,
    "MDS_CLIENT_RECALL": 20,
    "MDS_CLIENT_OLDEST_TID": 20,
    "MDS_INSUFFICIENT_STANDBY": 20,
    # manutenzione e configurazione
    "PG_NOT_SCRUBBED": 15,
    "PG_NOT_DEEP_SCRUBBED": 15,
    "POOL_SCRUB_FLAGS": 15,
    "TOO_FEW_PGS": 10,
    "TOO_MANY_PGS": 20,
    "POOL_TOO_FEW_PGS": 10,
    "POOL_TOO_MANY_PGS": 10,
    "POOL_PG_NUM_NOT_POWER_OF_TWO": 5,
    "POOL_APP_NOT_ENABLED": 5,
    "AUTH_INSECURE_GLOBAL_ID_RECLAIM": 10,
    "AUTH_INSECURE_GLOBAL_ID_RECLAIM_ALLOWED": 10,
    "MON_MSGR2_NOT_ENABLED": 5,
    "TELEMETRY_CHANGED": 5,
}

# Area del punteggio a cui appartiene un check (vedi core/scoring.py): lo
# stesso guasto visto da HEALTH e dal modulo specifico conta una volta sola.
CHECK_AREAS = (
    ("spazio", re.compile(r"FULL$")),
    ("prestazioni", re.compile(r"^SLOW_OPS|^BLUESTORE_SLOW|^BLOCK_DEVICE_STALLED|^BLUEFS_SPILLOVER|^DEVICE_HEALTH")),
    ("dati", re.compile(r"^PG_|^OSD_|^OBJECT_|^OSDMAP_")),
    ("cephfs", re.compile(r"^MDS_|^FS_")),
    ("mon", re.compile(r"^MON_")),
    ("gestione", re.compile(r"^MGR_|^CEPHADM_|^UPGRADE_|^DAEMON_OLD")),
    ("eventi", re.compile(r"^RECENT_")),
    ("configurazione", re.compile(r"^POOL_|PGS$|^AUTH_|^TELEMETRY|^TOO_FEW_OSDS")),
)


def check_area(check_name):
    for area, pattern in CHECK_AREAS:
        if pattern.search(check_name):
            return area
    return "salute"


# Check che riguardano un host: se nessuno degli host citati ha OSD o MON il
# problema non tocca i dati Ceph (es. compute senza dischi spento).
HOST_CHECKS = {"CEPHADM_HOST_CHECK_FAILED", "CEPHADM_REFRESH_FAILED", "CEPHADM_FAILED_DAEMON"}
HOST_WITHOUT_DATA_RISK = 15


def _detail_messages(data, check_name):
    detail = as_dict(as_dict(as_dict(data.get("health_detail")).get("checks")).get(check_name))
    return [str(as_dict(d).get("message", "")) for d in as_list(detail.get("detail"))]


def _maintenance_only(summary):
    """True se il messaggio OSDMAP_FLAGS cita solo flag di manutenzione."""
    match = re.search(r"([a-z,-]+)\s+flag\(s\)\s+set", summary, re.IGNORECASE)
    if not match:
        return False
    flags = {f for f in match.group(1).lower().split(",") if f}
    return bool(flags) and flags <= MAINTENANCE_FLAGS


def _hosts_in_check(data, check_name, summary):
    text = " ".join([summary] + _detail_messages(data, check_name))
    known = known_hosts(data)
    found = {h for h in known if re.search(rf"\b{re.escape(h)}\b", text)}
    if not found:
        found = set(re.findall(r"host (\S+?)[\s(:,]", text + " "))
    if not found and check_name == "CEPHADM_HOST_CHECK_FAILED":
        # 'ceph -s' riporta solo "N hosts fail cephadm check": si usano gli
        # host offline di 'orch host ls'
        found = {
            str(h.get("hostname"))
            for h in as_list(data.get("orch_host_ls"), ("hosts", "items"))
            if isinstance(h, dict) and str(h.get("status", "")).lower() == "offline"
        }
    return found


def check_risk(data, check_name, details, status):
    """(peso, nota) di un singolo check."""
    severity = str(as_dict(details).get("severity", status))
    default = 100 if severity == "HEALTH_ERR" else 50
    if as_dict(details).get("muted"):
        # 'ceph health mute' e' una decisione dell'operatore: si mostra ma non
        # pesa. Il problema sottostante resta valutato dai moduli specifici.
        return 0, "silenziato con 'ceph health mute'"
    summary = _get_summary(details)
    if check_name == "OSDMAP_FLAGS" and _maintenance_only(summary):
        return MAINTENANCE_RISK, "flag di manutenzione pianificata"
    if check_name in HOST_CHECKS:
        hosts = _hosts_in_check(data, check_name, summary)
        with_data = data_hosts(data)
        if hosts and with_data and not (hosts & with_data):
            return HOST_WITHOUT_DATA_RISK, "host senza OSD ne' MON: " + ", ".join(sorted(hosts))
    if check_name == "PG_DAMAGED" and "unfound" in summary:
        return 100, None
    if severity == "HEALTH_ERR" and check_name not in ("PG_DAMAGED", "OSD_SCRUB_ERRORS", "MGR_MODULE_ERROR"):
        # il peso ridotto vale per la severita' abituale del check
        return 100, None
    return CHECK_WEIGHTS.get(check_name, default), None


def analyze(data):
    result = {"name": "HEALTH", "risk": 0, "messages": [], "suggestions": [], "areas": {}}

    status_raw = data.get("status", {})
    status_data = status_raw if isinstance(status_raw, dict) else {}
    health_raw = status_data.get("health", {})
    health_data = health_raw if isinstance(health_raw, dict) else {}
    status = health_data.get("status", "UNKNOWN")
    if not isinstance(status, str):
        status = "UNKNOWN"

    # Rileva se il cluster e' gestito da rook (non cephadm): se si',
    # CEPHADM_STRAY_DAEMON / CEPHADM_STRAY_HOST sono falsi positivi
    # strutturali — Ceph non riconosce rook come orchestratore legittimo e
    # segnala ogni daemon/host come "non gestito da cephadm", anche quando
    # e' perfettamente gestito da rook.
    is_rook_managed = is_rook(data)
    KNOWN_FALSE_POSITIVES_ROOK = {"CEPHADM_STRAY_DAEMON", "CEPHADM_STRAY_HOST"}

    # Check per cui esiste un modulo dedicato con analisi automatica piu'
    # approfondita (cross-reference con altri dati raccolti). Per questi,
    # HEALTH non assegna piu' il rischio pieno 50/100: sarebbe un doppio
    # conteggio, perche' il modulo dedicato calcola il rischio reale
    # (es. "evento transitorio" -> rischio basso, "outlier confermato" ->
    # rischio alto) e contribuisce separatamente allo ScoreEngine. HEALTH
    # si limita a segnalare la presenza del check con un rischio minimo.
    CHECKS_WITH_DEDICATED_MODULE = {
        "BLUESTORE_SLOW_OP_ALERT": "BLUESTORE SLOW OPS",
    }
    DELEGATED_PRESENCE_RISK = 5

    if status == "HEALTH_OK":
        # Con tutti i check silenziati Ceph dichiara HEALTH_OK ma li elenca ancora.
        muted = as_dict(health_data.get("checks"))
        if muted:
            result["messages"].append(f"Stato del cluster: HEALTH_OK con {len(muted)} check silenziati")
            for check_name, details in muted.items():
                result["messages"].append(f"[SILENZIATO] {check_name}: {_get_summary(details)}")
        else:
            result["messages"].append("Stato del cluster: HEALTH_OK (Nessun problema rilevato)")
    else:
        checks_raw = health_data.get("checks", {})
        checks = checks_raw if isinstance(checks_raw, dict) else {}

        if status == "UNKNOWN":
            # Non trasformare un fallimento della raccolta in "cluster sano".
            result["risk"] = 25
            result["messages"].append("Stato del cluster: non disponibile (dati non disponibili)")
            result["suggestions"].append("Verificare che collect.sh abbia raccolto status.json")
        elif not checks:
            # HEALTH_WARN/ERR senza dettagli: non e' possibile stabilire che
            # i check siano falsi positivi. Il rischio resta alto.
            result["risk"] = 50 if status == "HEALTH_WARN" else 100
            result["messages"].append(
                f"Stato del cluster: {status} ma check non disponibili "
                f"(dati non disponibili): non e' possibile valutare le allerte"
            )
            result["suggestions"].append("Verificare il contenuto di status.json e health_detail.json")
        else:
            relevant_checks = {}
            filtered_checks = {}
            for check_name, details in checks.items():
                if is_rook_managed and check_name in KNOWN_FALSE_POSITIVES_ROOK:
                    filtered_checks[check_name] = details
                else:
                    relevant_checks[check_name] = details

            if relevant_checks:
                # Se TUTTI i check attivi hanno un modulo dedicato, il rischio
                # pieno lo decidono quei moduli: qui resta solo una presenza
                # minima. Se c'e' anche un solo check non delegato, quello
                # guida la severita' piena (e' un problema non ancora
                # approfondito da nessun modulo specifico).
                non_delegated = [c for c in relevant_checks if c not in CHECKS_WITH_DEDICATED_MODULE]
                weights = {c: check_risk(data, c, relevant_checks[c], status) for c in non_delegated}
                for check_name in relevant_checks:
                    weight = weights.get(check_name, (DELEGATED_PRESENCE_RISK, None))[0]
                    if weight:
                        area = check_area(check_name)
                        result["areas"][area] = max(result["areas"].get(area, 0), weight)
                # il check piu' grave decide il rischio del modulo
                result["risk"] = max(result["areas"].values(), default=0)

                for check_name, details in relevant_checks.items():
                    summary = _get_summary(details)
                    note = weights.get(check_name, (None, None))[1]
                    suffix = f" ({note})" if note else ""
                    result["messages"].append(f"[{status}] {check_name}: {summary}{suffix}")
                    if check_name in CHECKS_WITH_DEDICATED_MODULE:
                        result["suggestions"].append(
                            f"Vedi modulo dedicato '{CHECKS_WITH_DEDICATED_MODULE[check_name]}' "
                            f"per analisi automatica (OSD coinvolto, confronto latenze)"
                        )
                    elif not as_dict(details).get("muted"):
                        result["suggestions"].append(f"Investigare l'allerta: {check_name}")
            else:
                # Tutti i check attivi erano falsi positivi noti su rook:
                # il cluster e' di fatto sano, il risk resta a 0.
                result["messages"].append(
                    f"Stato del cluster: {status}, ma tutti i check attivi sono "
                    f"falsi positivi noti per ambienti rook — trattato come "
                    f"sano ai fini del rischio (dettaglio sotto)"
                )

            for check_name, details in filtered_checks.items():
                summary = _get_summary(details)
                result["messages"].append(
                    f"[INFO, ignorato ai fini del rischio] {check_name}: {summary} "
                    f"— atteso su cluster gestiti da rook (Ceph non riconosce "
                    f"rook come orchestratore, a differenza di cephadm)"
                )

    # Fase 2: il manifest riporta lo stato dello snapshot precedente.
    # La transizione e' un'informazione temporale (R20): non aggiunge
    # rischio perche' la causa va cercata nei moduli che l'hanno generata.
    manifest_raw = data.get("manifest", {})
    manifest = manifest_raw if isinstance(manifest_raw, dict) else {}
    previous = manifest.get("health_prev")
    current = manifest.get("health_now")
    if isinstance(previous, str) and isinstance(current, str) and previous != current:
        result["messages"].append(f"Transizione health tra snapshot: {previous} -> {current} (R20)")

    return result
