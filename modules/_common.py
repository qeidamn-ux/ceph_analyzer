"""Parser condivisi dei JSON di Ceph, usati dai moduli e da core/facts.py.

Un formato JSON si legge in un solo punto, qui: prima ogni modulo aveva la
propria copia e alcune cercavano campi che Ceph non produce. Le forme attese
sono quelle verificate su un cluster Squid 19.2.3 (tests/fixtures/).

Tutti i parsing sono difensivi: un file vuoto, troncato o in un formato
leggermente diverso non deve mai far cadere l'intero report.
"""

import datetime
import re


def as_dict(value):
    return value if isinstance(value, dict) else {}


def as_list(value, wrapper_keys=()):
    """Ritorna una lista; per i dict accetta chiavi contenitore note."""
    if isinstance(value, list):
        return value
    if isinstance(value, dict):
        for key in wrapper_keys:
            nested = value.get(key)
            if isinstance(nested, list):
                return nested
    return []


def as_number(value, default=0):
    """Numero da JSON Ceph (a volte e' una stringa)."""
    if isinstance(value, bool):
        return default
    if isinstance(value, (int, float)):
        return value
    if isinstance(value, str):
        try:
            return float(value.strip())
        except ValueError:
            return default
    return default


def used_percent(used, available):
    """Percentuale di occupazione calcolata da used/(used+available)."""
    used = max(as_number(used), 0)
    available = max(as_number(available), 0)
    total = used + available
    return (100.0 * used / total) if total else 0.0


def mean(values):
    values = [as_number(v) for v in values]
    return (sum(values) / len(values)) if values else 0.0


def median(values):
    values = sorted(as_number(v) for v in values)
    if not values:
        return 0.0
    middle = len(values) // 2
    if len(values) % 2:
        return values[middle]
    return (values[middle - 1] + values[middle]) / 2


def device_classes(value):
    """Mappa {id_osd: classe} da crush tree --show-shadow.

    Accetta sia il formato a lista di nodi sia quello a dizionario
    {'osd.0': {'class': 'ssd'}, ...}.
    """
    result = {}
    if not isinstance(value, dict):
        return result

    nodes = value.get("nodes")
    if isinstance(nodes, list):
        for node in nodes:
            if not isinstance(node, dict):
                continue
            name = str(node.get("name", ""))
            if name.startswith("osd."):
                # JSON reale di 'osd crush tree --show-shadow': 'device_class'.
                result[name[4:]] = node.get("device_class", node.get("class"))
        return result

    for name, node in value.items():
        if not str(name).startswith("osd."):
            continue
        osd_id = str(name)[4:]
        if isinstance(node, dict):
            result[osd_id] = node.get("class")
        elif isinstance(node, str):
            result[osd_id] = node
    return result


def truthy(value):
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return value.strip().lower() in ("1", "true", "yes", "on")
    return as_number(value) != 0


def is_rook(data):
    """True se lo snapshot viene da un cluster Rook (pod raccolti o kubectl)."""
    data = as_dict(data)
    if any(as_list(as_dict(data.get(key)).get("items")) for key in ("mon_pods_k8s", "mds_pods_k8s")):
        return True
    command = str(as_dict(data.get("manifest")).get("ceph_command", "")).lower()
    return "kubectl" in command or "rook" in command


# ---------------------------------------------------------------------------
# OSD: latenze, modello del disco, peering bloccato
# ---------------------------------------------------------------------------
# Soglie operative (attenzione, critica) in ms per classe. Non sono valori
# ufficiali di Ceph: servono a non giudicare un NVMe con il metro di un HDD.
LATENCY_LIMITS_MS = {"hdd": (50, 100), "ssd": (20, 40), "nvme": (10, 25)}
LATENCY_LIMITS_DEFAULT = LATENCY_LIMITS_MS["hdd"]


def latency_limits(device_class):
    return LATENCY_LIMITS_MS.get(str(device_class).lower(), LATENCY_LIMITS_DEFAULT)


def osd_latencies(raw):
    """Mappa {id_osd: latenza ms} da 'ceph osd perf'.

    Con BlueStore commit e apply sono la STESSA misura (BSPerfTracker le
    legge entrambe dal commit): si prende il massimo, non la somma, che
    raddoppiava il valore reale.
    """
    raw = as_dict(raw)
    stats = as_dict(raw.get("osdstats")) or raw
    result = {}
    for info in as_list(stats.get("osd_perf_infos")):
        if not isinstance(info, dict) or info.get("id") is None or isinstance(info["id"], bool):
            continue
        perf = as_dict(info.get("perf_stats"))
        result[str(info["id"])] = max(
            as_number(perf.get("commit_latency_ms")),
            as_number(perf.get("apply_latency_ms")),
        )
    return result


def _model_from_device_id(device_id):
    """'SAMSUNG_MZ7LH960_S45NNA0M123456' -> 'SAMSUNG_MZ7LH960' (toglie il seriale)."""
    text = str(device_id).strip()
    return text.rsplit("_", 1)[0] if "_" in text else text


def osd_metadata_entries(data):
    raw = as_dict(data).get("osd_metadata")
    return [entry for entry in as_list(raw) if isinstance(entry, dict) and entry.get("id") is not None]


def osd_models(data):
    """Mappa {id_osd: modello} da 'osd metadata' (device_ids) o 'device ls'.

    'osd metadata' non ha un campo device_model: il modello sta in
    device_ids, nella forma 'sda=PRODUTTORE_MODELLO_SERIALE,...'. Con DB/WAL
    separati si sceglie il disco dei dati (bluestore_bdev_devices).
    """
    result = {}
    for entry in osd_metadata_entries(data):
        pairs = [item.split("=", 1) for item in str(entry.get("device_ids") or "").split(",") if "=" in item]
        ids = {name.strip(): value for name, value in pairs if value.strip()}
        if not ids:
            continue
        data_devices = str(entry.get("bluestore_bdev_devices") or "").split(",")
        chosen = next((ids[name.strip()] for name in data_devices if name.strip() in ids), None)
        result[str(entry["id"])] = _model_from_device_id(chosen or next(iter(ids.values())))
    for device in as_list(as_dict(data).get("device_ls")):
        if not isinstance(device, dict) or not device.get("devid"):
            continue
        for daemon in as_list(device.get("daemons")):
            if str(daemon).startswith("osd."):
                result.setdefault(str(daemon)[4:], _model_from_device_id(device["devid"]))
    return result


def osd_classes(data):
    """Mappa {id_osd: classe} da crush tree, osd tree e osd metadata."""
    data = as_dict(data)
    result = {}
    for key in ("device_class", "crush_tree", "osd_tree"):
        for osd_id, name in device_classes(data.get(key)).items():
            if name:
                result.setdefault(osd_id, name)
    for entry in osd_metadata_entries(data):
        if entry.get("default_device_class"):
            result.setdefault(str(entry["id"]), entry["default_device_class"])
    return result


def blocking_osds(raw):
    """[(id_osd, numero PG bloccati)] da 'ceph osd blocked-by'.

    Il comando elenca gli OSD che impediscono il peering di altri OSD: non
    conta operazioni client bloccate.
    """
    infos = as_list(as_dict(as_dict(raw).get("osd_blocked_by")).get("osd_blocked_by_infos"))
    return [
        (entry["id"], int(as_number(entry.get("num_blocked"))))
        for entry in infos
        if isinstance(entry, dict) and entry.get("id") is not None
    ]


def nearfull_osds(osd_df, threshold):
    """['osd.3 (91%)', ...] da 'ceph osd df' oltre la soglia percentuale."""
    result = []
    for node in as_list(as_dict(osd_df).get("nodes")):
        if not isinstance(node, dict) or str(node.get("type", "")).lower() != "osd":
            continue
        total = as_number(node.get("kb"))
        if total <= 0:
            continue
        used = as_number(node.get("kb_used"))
        pct = used_percent(used, total - used)
        if pct >= threshold:
            result.append(f"osd.{node.get('id', '?')} ({pct:.0f}%)")
    return result


# ---------------------------------------------------------------------------
# PG, pool
# ---------------------------------------------------------------------------
def pg_states(data):
    """Mappa {stato: numero di PG} da 'pg stat' o, in mancanza, da 'ceph -s'."""
    data = as_dict(data)
    pg_stat = as_dict(data.get("pg_stat"))
    entries = as_list(as_dict(pg_stat.get("pg_summary")).get("num_pg_by_state")) or as_list(pg_stat.get("pgs_by_state"))
    if not entries:
        entries = as_list(as_dict(as_dict(data.get("status")).get("pgmap")).get("pgs_by_state"))
    result = {}
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        name = entry.get("name", entry.get("state_name"))
        if isinstance(name, str) and name:
            result[name] = result.get(name, 0) + int(as_number(entry.get("num", entry.get("count"))))
    return result


def stuck_pgs(raw):
    """Mappa {stato: numero di PG} da 'ceph pg dump_stuck'."""
    counts = {}
    for entry in as_list(raw, ("stuck_pg_stats",)):
        if isinstance(entry, dict):
            state = str(entry.get("state", "unknown"))
            counts[state] = counts.get(state, 0) + 1
    return counts


def recovering_pools(raw):
    """Pool con recovery in corso da 'ceph osd pool stats'."""
    result = []
    for entry in as_list(raw):
        if not isinstance(entry, dict):
            continue
        rates = as_dict(entry.get("recovery_rate"))
        if any(as_number(rates.get(f"recovering_{unit}_per_sec")) > 0 for unit in ("objects", "bytes", "keys")):
            result.append(str(entry.get("pool_name", "N/A")))
    return result


def autoscale_settings(raw):
    """Mappa {pool: {mode, target, used}} da 'osd pool autoscale-status'.

    target e' None se non impostato (Ceph scrive target_bytes = 0); target e
    used sono entrambi byte logici, cioe' prima della replica.
    """
    result = {}
    for entry in as_list(raw):
        if not isinstance(entry, dict) or not entry.get("pool_name"):
            continue
        target = as_number(entry.get("target_bytes"))
        result[str(entry["pool_name"])] = {
            "mode": str(entry.get("pg_autoscale_mode", "")).lower(),
            "target": target if target > 0 else None,
            "used": as_number(entry.get("logical_used")),
        }
    return result


def pool_scrub_flags(settings):
    """Flag che disattivano lo scrub in 'ceph osd pool get <pool> all'."""
    settings = as_dict(settings)
    return [flag for flag in ("noscrub", "nodeep-scrub") if truthy(settings.get(flag))]


# ---------------------------------------------------------------------------
# MGR, crash
# ---------------------------------------------------------------------------
def mgr_modules(raw):
    """(attivi, disattivati) da 'ceph mgr module ls'.

    enabled_modules e always_on_modules sono stringhe, disabled_modules sono
    oggetti con 'name': str() sull'oggetto rendeva il nome irriconoscibile.
    """

    def names(key):
        result = set()
        for item in as_list(as_dict(raw).get(key)):
            name = item.get("name") if isinstance(item, dict) else item
            if isinstance(name, str) and name:
                result.add(name)
        return result

    enabled = names("enabled_modules") | names("always_on_modules")
    return enabled, names("disabled_modules") - enabled


def new_crashes(raw):
    """Crash report non ancora archiviati.

    Il collector usa 'crash ls-new'; gli snapshot precedenti contengono
    'crash ls', che elenca anche quelli archiviati (campo 'archived').
    """
    return [entry for entry in as_list(raw) if isinstance(entry, dict) and not entry.get("archived")]


# ---------------------------------------------------------------------------
# CephFS
# ---------------------------------------------------------------------------
def cephfs_filesystems(data):
    """Stato dei filesystem da 'fs dump' (o 'mds stat'), con i client di 'fs status'.

    Ritorna una lista di dict: name, active, standby_replay, failed, damaged,
    laggy, wanted, standby (globali + standby-replay), clients (None se ignoti).
    """
    data = as_dict(data)
    fs_status = as_dict(data.get("fs_status"))
    clients = {
        str(entry.get("fs")): int(as_number(entry.get("clients")))
        for entry in as_list(fs_status.get("clients"))
        if isinstance(entry, dict)
    }

    fsmap = as_dict(data.get("fs_dump"))
    if not as_list(fsmap.get("filesystems")):
        fsmap = as_dict(as_dict(data.get("mds_stat")).get("fsmap"))
    global_standby = len(as_list(fsmap.get("standbys")))

    result = []
    for filesystem in as_list(fsmap.get("filesystems")):
        mdsmap = as_dict(as_dict(filesystem).get("mdsmap"))
        if not mdsmap:
            continue
        name = str(mdsmap.get("fs_name", "N/A"))
        daemons = [d for d in as_dict(mdsmap.get("info")).values() if isinstance(d, dict)]
        by_state = {}
        for daemon in daemons:
            by_state.setdefault(str(daemon.get("state", "")), []).append(str(daemon.get("name", "?")))
        replay = by_state.get("up:standby-replay", [])
        result.append(
            {
                "name": name,
                "active": by_state.get("up:active", []),
                "standby_replay": replay,
                "standby": len(replay) + global_standby,
                "wanted": int(as_number(mdsmap.get("standby_count_wanted"))),
                "failed": as_list(mdsmap.get("failed")),
                "damaged": as_list(mdsmap.get("damaged")),
                "laggy": [str(d.get("name", "?")) for d in daemons if d.get("laggy_since")],
                "clients": clients.get(name),
            }
        )
    return result


def mds_roles(data):
    """Mappa {nome demone MDS: 'active' | 'standby-replay' | ...}."""
    result = {}
    for filesystem in cephfs_filesystems(data):
        result.update(dict.fromkeys(filesystem["standby_replay"], "standby-replay"))
        result.update(dict.fromkeys(filesystem["active"], "active"))
    return result


# Default di mds_log_max_segments da Nautilus in poi; Ceph alza MDS_TRIM oltre
# mds_log_warn_factor (2.0) volte questo limite.
MDS_LOG_MAX_SEGMENTS = 128
MDS_LOG_WARN_FACTOR = 2.0


def config_value(data, name):
    """Valore di un'opzione in 'ceph config dump', None se non impostata."""
    raw = as_dict(data).get("config_dump")
    for entry in as_list(raw, ("config",)):
        if isinstance(entry, dict) and entry.get("name") == name:
            return entry.get("value")
    return None


def mds_trim_backlog(data):
    """Demoni MDS con piu' segmenti di journal del limite: {nome: (segmenti, soglia)}.

    E' lo stesso criterio di MDS_TRIM. Il rapporto evtrm/evadd usato prima
    non misura un ritardo: un MDS sano trattiene sempre fino a
    mds_log_max_segments segmenti, quindi il rapporto resta basso finche' il
    journal non ha visto molte volte quel volume.
    """
    limit = as_number(config_value(data, "mds_log_max_segments")) or MDS_LOG_MAX_SEGMENTS
    factor = as_number(config_value(data, "mds_log_warn_factor")) or MDS_LOG_WARN_FACTOR
    threshold = int(limit * factor)
    result = {}
    for name, dump in as_dict(as_dict(data).get("mds_perf_dump_by_daemon")).items():
        segments = as_number(as_dict(as_dict(dump).get("mds_log")).get("seg"))
        if segments > threshold:
            result[str(name)] = (int(segments), threshold)
    return result


def osd_host_map(data):
    """Mappa {id_osd: host} da osd_tree e osd_metadata.

    Le due fonti sono complementari: osd_tree contiene la topologia
    aggiornata, osd_metadata i metadati per OSD raccolti dal collector.
    """
    data = as_dict(data)
    result = {}
    tree = data.get("osd_tree")
    nodes = as_list(as_dict(tree).get("nodes"), ("nodes",)) if isinstance(tree, dict) else as_list(tree)
    for node in nodes:
        if not isinstance(node, dict) or str(node.get("type", "")).lower() != "host":
            continue
        host = node.get("name")
        if not host:
            continue
        for child in as_list(node.get("children"), ("children", "items", "osds")):
            if isinstance(child, bool) or child is None:
                continue
            result[str(child)] = str(host)

    for entry in osd_metadata_entries(data):
        host = entry.get("hostname")
        if host:
            result.setdefault(str(entry["id"]), str(host))
    return result


def data_hosts(data):
    """Host che portano dati o quorum: bucket host con OSD + host dei MON.

    Serve a pesare gli allarmi per host: un compute senza OSD ne' MON (es.
    node07) offline non mette a rischio i dati Ceph.
    """
    hosts = set()
    for key in ("osd_tree", "crush_tree"):
        raw = data.get(key)
        nodes = as_list(raw.get("nodes")) if isinstance(raw, dict) else as_list(raw)
        for node in nodes:
            if isinstance(node, dict) and str(node.get("type", "")).lower() == "host" and as_list(node.get("children")):
                hosts.add(str(node.get("name")))
    for mon in as_list(as_dict(data.get("mon_dump")).get("mons")):
        if isinstance(mon, dict) and mon.get("name"):
            hosts.add(str(mon["name"]))
    return hosts


def known_hosts(data):
    """Tutti gli host noti (orch host ls + host con dati)."""
    hosts = data_hosts(data)
    for entry in as_list(data.get("orch_host_ls"), ("hosts", "items")):
        if isinstance(entry, dict) and entry.get("hostname"):
            hosts.add(str(entry["hostname"]))
    return hosts


# ---------------------------------------------------------------------------
# Log Ceph: solo eventi recenti e non rientrati
# ---------------------------------------------------------------------------
LOG_WINDOW_HOURS = 24
HEALTHY_MARKERS = ("cluster is now healthy",)


def _log_text(entry):
    if isinstance(entry, str):
        return entry
    if isinstance(entry, dict):
        text = entry.get("message", entry.get("msg", entry.get("log", "")))
        return text if isinstance(text, str) else ""
    return ""


def _log_stamp(entry):
    """Ora dell'evento da 'ceph log last -f json' ('stamp'), None se assente."""
    if not isinstance(entry, dict):
        return None
    raw = entry.get("stamp")
    if not isinstance(raw, str) or not raw:
        return None
    text = raw.strip().replace("Z", "+00:00")
    # formati Ceph: 2026-12-15T11:00:00.123456+0000 / +00:00
    if len(text) > 5 and text[-5] in "+-" and text[-3] != ":":
        text = text[:-2] + ":" + text[-2:]
    try:
        stamp = datetime.datetime.fromisoformat(text)
    except ValueError:
        return None
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=datetime.timezone.utc)
    return stamp


def _reference_time(data, stamps):
    manifest = as_dict(data.get("manifest"))
    raw = manifest.get("timestamp_utc")
    ref = None
    if isinstance(raw, str):
        try:
            ref = datetime.datetime.fromisoformat(raw)
            if ref.tzinfo is None:
                ref = ref.replace(tzinfo=datetime.timezone.utc)
        except ValueError:
            ref = None
    latest = max(stamps) if stamps else None
    if ref and latest:
        return max(ref, latest)
    return ref or latest


def split_log_lines(data, window_hours=LOG_WINDOW_HOURS):
    """Divide le righe di ceph_log in (attive, rientrate).

    'ceph log last 2000' contiene giorni di storia: un OSD down di ieri,
    gia' tornato up, non e' un problema di oggi. Una riga e' RIENTRATA se e'
    precedente all'ultimo "Cluster is now healthy" oppure piu' vecchia di
    window_hours rispetto allo snapshot. Senza 'stamp' nei log (formati
    vecchi) tutte le righe restano attive, come prima.
    """
    entries = [e for e in as_list(data.get("ceph_log"), ("logs", "entries", "messages"))]
    items = [(_log_text(e), _log_stamp(e)) for e in entries]
    items = [(t, s) for t, s in items if t]
    stamps = [s for _, s in items if s is not None]
    ref = _reference_time(data, stamps)

    healthy_at = None
    for text, stamp in items:
        if stamp is not None and any(m in text.lower() for m in HEALTHY_MARKERS):
            healthy_at = stamp if healthy_at is None else max(healthy_at, stamp)

    active, resolved = [], []
    for text, stamp in items:
        if stamp is None or ref is None:
            active.append(text)
            continue
        old = ref - stamp > datetime.timedelta(hours=window_hours)
        cleared = healthy_at is not None and stamp <= healthy_at
        (resolved if old or cleared else active).append(text)
    return active, resolved


# ---------------------------------------------------------------------------
# Log Ceph: errori e riavvii
# ---------------------------------------------------------------------------
# 'Health check failed/update/cleared' e 'Health detail' ripetono nel log gli
# stessi check gia' valutati dal modulo HEALTH: non sono errori in piu'.
HEALTH_ECHO = re.compile(r"^\s*(\[\w+\]\s*)?(health (check|detail)|overall health_|cluster is now healthy)", re.I)
ERROR_RE = re.compile(r"\b(errors?|failed|failure|timed out|timeout|refused|corrupt\w*)\b", re.I)
NO_ERROR_RE = re.compile(r"\b(0|no) errors?\b", re.I)
RESTART_RE = re.compile(
    r"\b(restart(ed|ing)?|shutdown|shutting down|stopped|killed|oom(killed)?|out of memory"
    r"|marked itself down|unresponsive)\b",
    re.I,
)


def log_errors(lines):
    return [
        line for line in lines if not HEALTH_ECHO.match(line) and ERROR_RE.search(line) and not NO_ERROR_RE.search(line)
    ]


def log_restarts(lines):
    return [line for line in lines if not HEALTH_ECHO.match(line) and RESTART_RE.search(line)]
