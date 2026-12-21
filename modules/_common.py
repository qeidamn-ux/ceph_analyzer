"""Utility condivise dai moduli che consumano i file raccolti ma finora
inuutilizzati (Fase 1 dello studio correlazioni).

Tutti i parsing sono difensivi: un file vuoto, troncato o in un formato
leggermente diverso tra Reef e Squid non deve mai far cadere l'intero report.
"""

import datetime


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


def cephfs_filesystems(value):
    """Lista dei filesystem CephFS da fs status / fs dump.

    Accetta i formati osservati tra Reef e Squid: lista diretta,
    {'filesystems': [...]} e {'fsmap': {'filesystems': [...]}}.
    """
    if isinstance(value, list):
        return [fs for fs in value if isinstance(fs, dict)]
    if not isinstance(value, dict):
        return []
    for key in ("fsmap", "filesystems", "fs_map"):
        nested = value.get(key)
        if isinstance(nested, dict):
            found = as_list(nested.get("filesystems"), ("filesystems",))
            if found:
                return [fs for fs in found if isinstance(fs, dict)]
        elif isinstance(nested, list):
            return [fs for fs in nested if isinstance(fs, dict)]
    return []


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

    raw = data.get("osd_metadata")
    if isinstance(raw, dict):
        raw = as_list(raw.get("osd_metadata"), ("osds", "nodes", "metadata"))
    for entry in as_list(raw):
        if not isinstance(entry, dict) or entry.get("id") is None:
            continue
        host = entry.get("host", entry.get("hostname"))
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
