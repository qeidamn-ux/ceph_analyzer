"""Motore di correlazione facts-only (Fase 3).

Le regole R1–R20 lavorano SOLO sui fatti normalizzati da ``core.facts``.
Non eseguono comandi sui cluster, non modificano dati e non cambiano il
risk score dei moduli: producono diagnosi con ``confidence``, ``evidence``,
azione consigliata e runbook di riferimento.

``confidence`` e' un peso fisso assegnato a mano a ogni regola: ordina le
regole per affidabilita' attesa, NON e' una probabilita' misurata e non cambia
con le evidenze del singolo caso. Con ``severity`` serve a filtrare gli avvisi,
non a scatenare azioni automatiche.
"""

import re

_MISSING = object()
# Default di mon_clock_drift_allowed: oltre, Ceph alza MON_CLOCK_SKEW.
SKEW_THRESHOLD = 0.05
CLIENT_RE = re.compile(r"client\.(\d+)")

# Quali file devono essere disponibili per poter dire che una regola
# NON scatta. Senza questi dati lo stato e' 'insufficient_data', non un
# falso negativo.
DATA_REQUIREMENTS = {
    "R1": ("health_detail", "osd_perf"),
    "R2": ("osd_perf",),
    "R3": ("health_detail", "osd_perf", "ceph_log"),
    "R4": ("pg_dump_stuck", "osd_blocked_ops", "osd_df"),
    "R5": ("pg_stat", "pool_detail"),
    "R6": ("pg_stat", "osd_stat"),
    "R7": ("time_sync", "mons"),
    "R8": ("mon_pods_k8s", "mons"),
    "R9": ("nodes_k8s", "mons"),
    "R10": ("mgr_dump",),
    "R11": ("health_detail", "mon_pods_k8s"),
    "R12": ("mds_cache_status_by_daemon", "mds_perf_dump_by_daemon"),
    "R13": ("mds_blocked_ops_by_daemon", "mds_session_ls_by_daemon"),
    "R14": ("auth", "events_failedmount_k8s"),
    "R15": ("crash", "ceph_log"),
    "R16": ("history", "osd_df"),
    "R17": ("pool_autoscale", "df"),
    "R18": ("orch_ps", "ceph_log"),
    "R19": ("mgr_modules", "pool_detail"),
    "R20": ("manifest", "osd_perf"),
}


def get_path(obj, path):
    """Legge 'a.b.c' da un dict; ritorna _MISSING se il percorso non esiste."""
    current = obj
    for part in path.split("."):
        if not isinstance(current, dict) or part not in current:
            return _MISSING
        current = current[part]
    return current


def _join(values, limit=5):
    values = [str(value) for value in values]
    text = ", ".join(values[:limit])
    if len(values) > limit:
        text += f", ... (+{len(values) - limit})"
    return text or "nessuno"


def _has_alert(facts, name):
    return name in facts["health"]["checks"]


# ---------------------------------------------------------------------------
# Evaluator: ritornano una lista di evidenze se la regola scatta, altrimenti None.
# ---------------------------------------------------------------------------
def r1(facts):
    if not _has_alert(facts, "BLUESTORE_SLOW_OP_ALERT"):
        return None
    osd = facts["osd"]
    latency = osd["latency_ms"]
    candidates = [oid for oid in osd["outlier_osds"] if oid in latency and oid in osd["slow_osds"]]
    if len(candidates) != 1:
        return None
    oid = candidates[0]
    evidence = [
        "BLUESTORE_SLOW_OP_ALERT attivo",
        f"osd.{oid}: latenza {latency[oid]:.1f} ms vs mediana cluster {osd['median_ms']:.1f} ms",
    ]
    model = osd["model_by_osd"].get(oid)
    if model:
        peers = sum(1 for value in osd["model_by_osd"].values() if str(value) == str(model))
        evidence.append(f"modello {model} condiviso da {peers} OSD (non sostituire tutti i dischi)")
    return evidence


def r2(facts):
    osd = facts["osd"]
    if not osd["shared_bottleneck"] or len(osd["slow_osds"]) < 2:
        return None
    evidence = [
        f"OSD lenti multipli: {_join('osd.' + oid for oid in osd['slow_osds'])}",
    ]
    hosts = {osd["host_by_osd"].get(oid) for oid in osd["slow_osds"]}
    classes = {osd["class_by_osd"].get(oid) for oid in osd["slow_osds"]}
    hosts.discard(None)
    classes.discard(None)
    if hosts:
        evidence.append(f"host condivisi: {_join(sorted(hosts))}")
    if classes:
        evidence.append(f"device class condivise: {_join(sorted(classes))}")
    return evidence


def r3(facts):
    if not _has_alert(facts, "BLUESTORE_SLOW_OP_ALERT"):
        return None
    osd, events = facts["osd"], facts["events"]
    if osd["slow_osds"] or not (events["log_errors"] or osd["improving_outliers"]):
        return None
    evidence = ["Alert presente ma nessun OSD sopra soglia nel campione corrente"]
    if events["log_errors"]:
        evidence.append(f"errori log nello stesso snapshot: {_join(events['log_errors'], 2)}")
    if osd["improving_outliers"]:
        evidence.append("outlier in miglioramento tra due campioni: " + _join(osd["improving_outliers"]))
    return evidence


def r4(facts):
    recovery, pg, osd = facts["recovery"], facts["pg"], facts["osd"]
    # toofull lo dichiara Ceph; altrimenti servono tutti gli indizi insieme.
    inferred = recovery["stalled"] and pg["stuck"] and osd["nearfull_osds"]
    if not (pg["toofull"] or inferred):
        return None
    evidence = []
    if pg["toofull"]:
        evidence.append(f"PG in backfill_toofull/recovery_toofull: {pg['toofull']}")
    if pg["stuck"]:
        evidence.append(f"PG bloccati: {sum(pg['stuck'].values())} ({_join(sorted(pg['stuck']))})")
    if recovery["blocked"]:
        evidence.append(f"OSD che bloccano il peering: {_join(recovery['blocking_osds'])}")
    if not recovery["active"]:
        evidence.append("nessun PG in recovery/backfill")
    if osd["nearfull_osds"]:
        evidence.append(f"OSD nearfull: {_join(osd['nearfull_osds'])}")
    return evidence


def r5(facts):
    pg, pools = facts["pg"], facts["pool"]["redundancy"]
    if not pg["inconsistent"]:
        return None
    weak = [name for name, cfg in pools.items() if cfg.get("size", 99) <= 2 and cfg.get("min_size", 99) <= 1]
    if not weak:
        return None
    return [
        f"PG inconsistenti: {pg['inconsistent']}",
        f"pool con size<=2 e min_size<=1: {_join(weak)}",
    ]


def r6(facts):
    pg, osd, recovery = facts["pg"], facts["osd"], facts["recovery"]
    if not (pg["degraded"] > 0 and osd["out"] > 0 and not recovery["active"]):
        return None
    return [
        f"PG degradati: {pg['degraded']}",
        f"OSD out: {osd['out']}",
        "nessuna recovery/backfill attiva: il cluster non puo' ricostruire i PG",
    ]


def r7(facts):
    # Con il quorum perso 'time-sync-status' non risponde: il caso osservabile
    # e' lo skew con uno o piu' MON gia' fuori da un quorum ancora valido.
    clock = facts["clock"]
    missing = clock["total_mons"] - len(clock["quorum"])
    if clock["max_offset_s"] <= SKEW_THRESHOLD or (missing <= 0 and not clock["quorum_mismatch"]):
        return None
    evidence = [f"offset clock massimo {clock['max_offset_s']:.3f}s (> {SKEW_THRESHOLD:.3f}s)"]
    if missing > 0:
        evidence.append(f"MON in quorum {len(clock['quorum'])}/{clock['total_mons']}")
    if clock["quorum_mismatch"]:
        evidence.append("quorum incoerente tra mon_dump.json e quorum_status.json")
    return evidence


def _mon_out_evidence(mon):
    """Prima evidenza di R8/R9, None se tutti i MON sono in quorum."""
    if not mon["total"] or len(mon["quorum"]) >= mon["total"]:
        return None
    required = mon["total"] // 2 + 1
    state = "perso" if len(mon["quorum"]) < required else "ridotto"
    return f"quorum {state}: {len(mon['quorum'])}/{mon['total']} (maggioranza {required})"


def r8(facts):
    mon = facts["mon"]
    quorum = _mon_out_evidence(mon)
    if not (quorum and mon["pending_without_node"]):
        return None
    return [quorum, "pod MON Pending senza nodeName: " + _join(mon["pending_without_node"])]


def r9(facts):
    mon = facts["mon"]
    quorum = _mon_out_evidence(mon)
    if not (quorum and mon["node_not_ready"]):
        return None
    return [quorum, "nodi Kubernetes non Ready: " + _join(mon["node_not_ready"])]


def r10(facts):
    mgr = facts["mgr"]
    if mgr["available"] is not False:
        return None
    evidence = ["MGR non disponibile"]
    if mgr["enabled_modules"]:
        evidence.append("moduli fermi con lui: " + _join(mgr["enabled_modules"]))
    if mgr["skipped_commands"]:
        evidence.append(f"dati non raccolti per questo motivo: {len(mgr['skipped_commands'])} file")
    return evidence


def r11(facts):
    if not (_has_alert(facts, "CEPHADM_STRAY_HOST") and facts["environment"]["is_rook"]):
        return None
    return [
        "CEPHADM_STRAY_HOST presente in health_detail",
        "ambiente Rook rilevato da pod Kubernetes/comando Ceph through kubectl",
    ]


def r12(facts):
    cephfs = facts["cephfs"]
    if not (cephfs["cache_growing"] and cephfs["trim_stalled"]):
        return None
    return [
        "cache MDS in crescita monotona su più raccolte, senza riavvii nel mezzo: " + _join(cephfs["cache_growing"]),
        "segmenti di journal oltre la soglia di MDS_TRIM: " + _join(cephfs["trim_stalled"]),
    ]


def r13(facts):
    cephfs = facts["cephfs"]
    sessions = set(cephfs["session_ids"])
    matched = []
    for reqid in cephfs["old_blocked_reqids"]:
        if any(int(client) in sessions for client in CLIENT_RE.findall(str(reqid))):
            matched.append(reqid)
    if not matched:
        return None
    return [
        "richieste bloccate da oltre 300s: " + _join(matched),
        "client ancora presenti in session ls: possibile client vivo con lock",
    ]


def r14(facts):
    cephfs, events = facts["cephfs"], facts["events"]
    if not (cephfs["auth_cap_missing"] and (events["pvc_pending"] or events["failed_mount"])):
        return None
    evidence = ["cap mds mancanti: " + _join(cephfs["auth_cap_missing"])]
    if events["failed_mount"]:
        evidence.append("eventi FailedMount: " + _join(events["failed_mount"], 2))
    if events["pvc_pending"]:
        evidence.append("eventi ProvisioningFailed: " + _join(events["pvc_pending"], 2))
    return evidence


def r15(facts):
    events, cephfs = facts["events"], facts["cephfs"]
    if not (events["mds_crashes"] > 0 and cephfs["mds_restarts"]):
        return None
    return [
        f"crash report MDS non archiviati: {events['mds_crashes']}",
        "restart/terminazione MDS nei log o nei pod: " + _join(cephfs["mds_restarts"], 2),
        "verificare la sequenza temporale prima di attribuire la causa all'OOM",
    ]


def r16(facts):
    history = facts["capacity"]["history"]
    nearfull = facts["osd"]["nearfull_osds"]
    if len(history) < 2 or not nearfull:
        return None
    points = [point for point in history if point.get("occupancy_pct")]
    if len(points) < 2:
        return None
    names = set(points[0]["occupancy_pct"])
    for point in points[1:]:
        names &= set(point["occupancy_pct"])
    growing = []
    for name in sorted(names):
        series = [point["occupancy_pct"][name] for point in points]
        if all(b >= a for a, b in zip(series, series[1:])) and series[-1] > series[0] * 1.1:
            growing.append(f"{name}: {series[0]:.0f}% -> {series[-1]:.0f}%")
    if not growing:
        return None
    counts = [len(point["nearfull_osds"]) for point in points] + [len(nearfull)]
    if not (all(b >= a for a, b in zip(counts, counts[1:])) and counts[-1] > counts[0]):
        return None
    return [
        "occupazione pool in crescita su più snapshot: " + _join(growing),
        f"OSD nearfull in aumento: {counts[0]} -> {counts[-1]}",
        f"nearfull attuali: {_join(nearfull)}",
    ]


def r17(facts):
    pools = facts["pool"]
    if not (pools["autoscale_off"] and pools["target_exceeded"]):
        return None
    occupancy = pools["occupancy_pct"]
    off = set(pools["autoscale_off"])
    exceeded = set(pools["target_exceeded"])
    interesting = []
    for name in sorted(off & exceeded):
        pct = occupancy.get(name)
        if pct is None:
            continue
        if pct < 20 or pct >= 85:
            interesting.append(f"{name} ({pct:.0f}%)")
    if not interesting:
        return None
    return [
        "autoscaler disattivato con target impostato: " + _join(sorted(off)),
        "utilizzo oltre il target: " + _join(sorted(exceeded)),
        "sizing manuale non coerente: " + _join(interesting),
    ]


def r18(facts):
    orchestrator = facts["orchestrator"]
    errors = facts["events"]["log_errors"]
    stopped = orchestrator["stopped_daemons"]
    if not stopped or not errors:
        return None
    found = []
    for daemon in stopped:
        # Nome completo del demone: cercare le singole parti ('rgw', 'os')
        # collegava un rgw fermo a un errore qualsiasi che parlava di 'osds'.
        name = str(daemon).split(" (")[0].strip()
        pattern = re.compile(rf"(?<![\w.-]){re.escape(name)}(?![\w-]|\.\w)")
        if any(pattern.search(error) for error in errors):
            found.append(daemon)
    if not found:
        return None
    return [
        "daemon non running: " + _join(found),
        "errori corrispondenti nei log: "
        + _join([e for e in errors if any(str(d).split(" (")[0].strip() in e for d in found)], 2),
    ]


def r19(facts):
    orchestrator, mgr = facts["orchestrator"], facts["mgr"]
    if not (orchestrator["nfs_clusters"] and "nfs" in mgr["disabled_modules"]):
        return None
    return [
        "servizio NFS presente: " + _join(orchestrator["nfs_clusters"]),
        "modulo MGR 'nfs' disattivato",
    ]


def r20(facts):
    env, osd = facts["environment"], facts["osd"]
    previous, current = env["health_prev"], env["health_now"]
    if not (isinstance(previous, str) and isinstance(current, str) and previous != current):
        return None
    if not osd["latency_jump"]:
        return None
    evidence = [f"transizione health: {previous} -> {current}"]
    if env["sample_interval_seconds"]:
        evidence.append(f"salto di latenza tra i due campioni a {env['sample_interval_seconds']:.0f}s")
    else:
        evidence.append("salto di latenza nello stesso intervallo di raccolta")
    return evidence


class Rule:
    def __init__(self, rid, title, severity, confidence, required, evaluate, action, runbook):
        self.id = rid
        self.title = title
        self.severity = severity
        self.confidence = confidence
        self.required = required
        self.evaluate = evaluate
        self.action = action
        self.runbook = runbook

    def missing(self, facts):
        return [label for path, label in self.required if get_path(facts, path) is _MISSING]


RULES = [
    Rule(
        "R1",
        "Disco OSD singolo in degrado",
        "high",
        0.85,
        [
            ("health.checks", "health.checks"),
            ("osd.latency_ms", "osd.latency_ms"),
            ("osd.outlier_osds", "osd.outlier_osds"),
            ("osd.model_by_osd", "osd.model_by_osd"),
        ],
        r1,
        "Verificare SMART/device info dell'OSD indicato; non sostituire tutti i dischi",
        "RB-01",
    ),
    Rule(
        "R2",
        "Bottleneck condiviso (host/rete/controller)",
        "high",
        0.80,
        [
            ("osd.latency_ms", "osd.latency_ms"),
            ("osd.slow_osds", "osd.slow_osds"),
            ("osd.class_by_osd", "osd.class_by_osd"),
            ("osd.host_by_osd", "osd.host_by_osd"),
        ],
        r2,
        "Verificare rete, controller e carico dell'host prima di sostituire i dischi",
        "RB-02",
    ),
    Rule(
        "R3",
        "Slow op transitorio o già rientrato",
        "low",
        0.65,
        [
            ("health.checks", "health.checks"),
            ("osd.latency_ms", "osd.latency_ms"),
            ("osd.slow_osds", "osd.slow_osds"),
            ("events.log_errors", "events.log_errors"),
            ("osd.improving_outliers", "osd.improving_outliers"),
        ],
        r3,
        "Monitorare con campioni ravvicinati; evitare azione immediata",
        "RB-03",
    ),
    Rule(
        "R4",
        "Recovery bloccata da mancanza di spazio",
        "critical",
        0.90,
        [
            ("pg.toofull", "pg.toofull"),
            ("pg.stuck", "pg.stuck"),
            ("recovery.stalled", "recovery.stalled"),
            ("recovery.active", "recovery.active"),
            ("osd.nearfull_osds", "osd.nearfull_osds"),
        ],
        r4,
        "Liberare o aggiungere capacità prima di repair/reweight",
        "RB-04",
    ),
    Rule(
        "R5",
        "PG inconsistenti su pool a ridondanza ridotta",
        "high",
        0.85,
        [("pg.inconsistent", "pg.inconsistent"), ("pool.redundancy", "pool.redundancy")],
        r5,
        "Verificare gli OSD acting prima di eseguire pg repair",
        "RB-05",
    ),
    Rule(
        "R6",
        "PG degradati senza capacità di recovery",
        "high",
        0.85,
        [("pg.degraded", "pg.degraded"), ("osd.out", "osd.out"), ("recovery.active", "recovery.active")],
        r6,
        "Ripristinare OSD/weight o aggiungere capacità",
        "RB-06",
    ),
    Rule(
        "R7",
        "Causa tempo (clock skew) invece dello storage",
        "high",
        0.90,
        [("clock.max_offset_s", "clock.max_offset_s"), ("clock.quorum", "clock.quorum")],
        r7,
        "Verificare NTP/chrony sui monitor prima di investigare lo storage",
        "RB-07",
    ),
    Rule(
        "R8",
        "MON fuori quorum: pod non schedulato",
        "high",
        0.85,
        [
            ("mon.total", "mon.total"),
            ("mon.quorum", "mon.quorum"),
            ("mon.pending_without_node", "mon.pending_without_node"),
        ],
        r8,
        "Verificare perche' lo scheduler non assegna un nodo al pod (cordon, affinity, volume)",
        "RB-08",
    ),
    Rule(
        "R9",
        "MON fuori quorum con nodo Kubernetes non Ready",
        "high",
        0.85,
        [("mon.total", "mon.total"), ("mon.quorum", "mon.quorum"), ("mon.node_not_ready", "mon.node_not_ready")],
        r9,
        "Riparare/drenare il nodo prima di intervenire sui MON",
        "RB-09",
    ),
    Rule(
        "R10",
        "MGR non disponibile: moduli e metriche fermi",
        "high",
        0.90,
        [("mgr.available", "mgr.available"), ("mgr.enabled_modules", "mgr.enabled_modules")],
        r10,
        "Verificare il MGR; non cercare la causa nei servizi che dipendono da lui",
        "RB-10",
    ),
    Rule(
        "R11",
        "CEPHADM_STRAY_HOST falso positivo su Rook",
        "info",
        0.95,
        [("health.checks", "health.checks"), ("environment.is_rook", "environment.is_rook")],
        r11,
        "Ignorare il check ai fini del rischio; verificare solo se l'ambiente è cephadm",
        "RB-11",
    ),
    Rule(
        "R12",
        "Cache MDS in crescita con trim fermo",
        "high",
        0.80,
        [
            ("cephfs.cache_growing", "cephfs.cache_growing"),
            ("cephfs.trim_stalled", "cephfs.trim_stalled"),
        ],
        r12,
        "Catturare le evidenze e pianificare un restart solo dopo verifica del ruolo",
        "RB-12",
    ),
    Rule(
        "R13",
        "Client vivo trattiene un lock MDS",
        "high",
        0.85,
        [("cephfs.old_blocked_reqids", "cephfs.old_blocked_reqids"), ("cephfs.session_ids", "cephfs.session_ids")],
        r13,
        "Verificare client/umount; non eseguire eviction cieca",
        "RB-13",
    ),
    Rule(
        "R14",
        "Credenziali CSI CephFS non corrette",
        "high",
        0.80,
        [
            ("cephfs.auth_cap_missing", "cephfs.auth_cap_missing"),
            ("events.pvc_pending", "events.pvc_pending"),
            ("events.failed_mount", "events.failed_mount"),
        ],
        r14,
        "Correggere keyring/cap dell'utente CSI",
        "RB-14",
    ),
    Rule(
        "R15",
        "Crash MDS dopo restart/OOM",
        "high",
        0.70,
        [("events.mds_crashes", "events.mds_crashes"), ("cephfs.mds_restarts", "cephfs.mds_restarts")],
        r15,
        "Verificare limiti memoria e cache del daemon",
        "RB-15",
    ),
    Rule(
        "R16",
        "Esaurimento capacità progressivo",
        "high",
        0.80,
        [("capacity.history", "capacity.history"), ("osd.nearfull_osds", "osd.nearfull_osds")],
        r16,
        "Pianificare l'espansione prima di raggiungere soglie critiche",
        "RB-16",
    ),
    Rule(
        "R17",
        "Sizing manuale non coerente con l'autoscaler",
        "medium",
        0.70,
        [
            ("pool.autoscale_off", "pool.autoscale_off"),
            ("pool.target_exceeded", "pool.target_exceeded"),
            ("pool.occupancy_pct", "pool.occupancy_pct"),
        ],
        r17,
        "Rivedere target e modalità di autoscale del pool",
        "RB-17",
    ),
    Rule(
        "R18",
        "Daemon non riavviato dopo crash",
        "high",
        0.80,
        [("orchestrator.stopped_daemons", "orchestrator.stopped_daemons"), ("events.log_errors", "events.log_errors")],
        r18,
        "Avviare il daemon via orch e verificare l'host",
        "RB-18",
    ),
    Rule(
        "R19",
        "Servizio NFS presente con modulo 'nfs' disattivato",
        "info",
        0.90,
        [("orchestrator.nfs_clusters", "orchestrator.nfs_clusters"), ("mgr.disabled_modules", "mgr.disabled_modules")],
        r19,
        "Abilitare il modulo nfs solo se il servizio è atteso",
        "RB-19",
    ),
    Rule(
        "R20",
        "Transizione HEALTH con salto di latenza",
        "high",
        0.80,
        [
            ("environment.health_prev", "environment.health_prev"),
            ("environment.health_now", "environment.health_now"),
            ("osd.latency_ms", "osd.latency_ms"),
            ("osd.latency_second_ms", "osd.latency_second_ms"),
        ],
        r20,
        "Correlare i timestamp prima di qualsiasi repair",
        "RB-20",
    ),
]


# Regole che hanno senso solo in un certo ambiente. Se i fatti dicono con
# certezza che l'ambiente manca (cluster cephadm, nessun CephFS) la regola e'
# 'not_applicable' invece di 'insufficient_data': altrimenti su un cluster
# cephadm senza CephFS 6 regole risultano sempre "dati insufficienti".
NEEDS_ROOK = {"R8", "R9", "R11", "R14"}
NEEDS_CEPHFS = {"R12", "R13", "R14", "R15"}
NEEDS_ORCH = {"R18"}


def not_applicable_reason(rule_id, facts):
    env = facts.get("environment", {}) if isinstance(facts, dict) else {}
    if not isinstance(env, dict):
        return None
    if rule_id in NEEDS_ROOK and env.get("rook_known") and env.get("is_rook") is False:
        return "cluster non Rook (cephadm/bare metal)"
    if rule_id in NEEDS_ORCH and env.get("has_orch") is False:
        return "demoni non gestiti da 'ceph orch'"
    if rule_id in NEEDS_CEPHFS and env.get("has_cephfs") is False:
        return "nessun filesystem CephFS nel cluster"
    return None


class Correlator:
    """Valuta le regole su un set di fatti e produce un report diagnostico."""

    def __init__(self, facts, rules=None):
        self.facts = facts if isinstance(facts, dict) else {}
        self.rules = list(rules if rules is not None else RULES)

    def diagnose(self):
        correlations = []
        for rule in self.rules:
            reason = not_applicable_reason(rule.id, self.facts)
            if reason:
                correlations.append(
                    {
                        "id": rule.id,
                        "title": rule.title,
                        "status": "not_applicable",
                        "confidence": rule.confidence,
                        "severity": rule.severity,
                        "evidence": [],
                        "missing": [],
                        "recommended_action": "",
                        "reason": reason,
                        "runbook": rule.runbook,
                    }
                )
                continue
            missing = rule.missing(self.facts)
            available = self.facts.get("available", {})
            missing.extend(
                f"dati non disponibili: {key}"
                for key in DATA_REQUIREMENTS.get(rule.id, ())
                if isinstance(available, dict) and not available.get(key)
            )
            if missing:
                correlations.append(
                    {
                        "id": rule.id,
                        "title": rule.title,
                        "status": "insufficient_data",
                        "confidence": rule.confidence,
                        "severity": rule.severity,
                        "evidence": [],
                        "missing": missing,
                        "recommended_action": "Verificare la disponibilità dei dati: " + ", ".join(missing),
                        "runbook": rule.runbook,
                    }
                )
                continue

            try:
                evidence = rule.evaluate(self.facts) or []
            except Exception as error:  # una regola non deve bloccare le altre
                correlations.append(
                    {
                        "id": rule.id,
                        "title": rule.title,
                        "status": "error",
                        "confidence": rule.confidence,
                        "severity": rule.severity,
                        "evidence": [],
                        "missing": [],
                        "error": str(error),
                        "recommended_action": "",
                        "runbook": rule.runbook,
                    }
                )
                continue

            status = "matched" if evidence else "not_matched"
            correlations.append(
                {
                    "id": rule.id,
                    "title": rule.title,
                    "status": status,
                    "confidence": rule.confidence,
                    "severity": rule.severity,
                    "evidence": [str(item) for item in evidence],
                    "missing": missing,
                    "recommended_action": rule.action if status == "matched" else "",
                    "runbook": rule.runbook,
                }
            )

        matched = [item["id"] for item in correlations if item["status"] == "matched"]
        insufficient = [item["id"] for item in correlations if item["status"] == "insufficient_data"]
        errors = [item["id"] for item in correlations if item["status"] == "error"]
        return {
            "framework_version": "8.9",
            "engine": "core.correlator",
            "rules_evaluated": len(self.rules),
            "correlations": correlations,
            "matched": matched,
            "insufficient_data": insufficient,
            "errors": errors,
            "summary": {
                "matched": len(matched),
                "not_matched": sum(1 for item in correlations if item["status"] == "not_matched"),
                "insufficient_data": len(insufficient),
                "not_applicable": sum(1 for item in correlations if item["status"] == "not_applicable"),
                "errors": len(errors),
                "alert_candidates": sum(
                    1
                    for item in correlations
                    if item["status"] == "matched"
                    and item["confidence"] >= 0.8
                    and item["severity"] in ("high", "critical")
                ),
            },
        }
