"""Confronto latenza OSD per device class e modelli hardware.

Seeds delle correlazioni R1/R2: un outlier isolato va gestito come singolo
disco, piu' OSD lenti sullo stesso host indicano un bottleneck condiviso
(rete/controller) e non giustificano sostituzioni multiple.
"""

from ._common import as_dict, as_list, as_number, device_classes, median, osd_host_map

OUTLIER_RATIO = 5.0
SHARED_RATIO = 3.0


def _metadata(data):
    raw = data.get("osd_metadata")
    if isinstance(raw, dict):
        raw = as_list(raw.get("osd_metadata"), ("osds", "nodes"))
    return [m for m in as_list(raw) if isinstance(m, dict)]


def _latencies(data, key="osd_perf"):
    stats = as_dict(data.get(key)).get("osdstats")
    infos = as_list(as_dict(stats).get("osd_perf_infos"), ("osd_perf_infos",))
    result = {}
    for info in infos:
        if not isinstance(info, dict) or info.get("id") is None:
            continue
        perf = as_dict(info.get("perf_stats"))
        commit = as_number(perf.get("commit_latency_ms"))
        apply = as_number(perf.get("apply_latency_ms"))
        result[str(info["id"])] = commit + apply
    return result


def analyze(data):
    result = {
        "name": "HARDWARE / DEVICE CLASS",
        "risk": 0,
        "messages": [],
        "suggestions": [],
        "signals": {"outlier_osds": []},
    }

    latencies = _latencies(data)
    if not latencies:
        result["messages"].append("Dati di latenza OSD non disponibili (osd_perf.json assente o vuoto)")
        return result

    classes = device_classes(data.get("device_class"))
    osd_hosts = osd_host_map(data)
    metadata = {}
    for entry in _metadata(data):
        if entry.get("id") is not None:
            metadata[str(entry["id"])] = entry

    grouped = {}
    baselines = {}
    outlier_baselines = {}
    for osd_id, latency in latencies.items():
        device_class = classes.get(osd_id, "unknown")
        grouped.setdefault(device_class, {})[osd_id] = latency

    for device_class, values in sorted(grouped.items()):
        baseline = median(list(values.values()))
        for osd_id in values:
            baselines[osd_id] = baseline
        result["messages"].append(f"Classe '{device_class}': {len(values)} OSD, latenza mediana {baseline:.1f} ms")
        if baseline <= 0:
            continue

        outliers = [(osd_id, latency) for osd_id, latency in values.items() if latency > baseline * OUTLIER_RATIO]
        for osd_id, latency in sorted(outliers):
            outlier_baselines[osd_id] = baseline
            result["signals"]["outlier_osds"].append(str(osd_id))
            result["risk"] += 35
            result["messages"].append(
                f"osd.{osd_id} ({device_class}): latenza {latency:.1f} ms "
                f"vs mediana {baseline:.1f} ms — OUTLIER ISOLATO (R1)"
            )
            result["suggestions"].append(
                f"Verificare 'ceph device info' e SMART di osd.{osd_id}; non sostituire tutti gli OSD"
            )

        slow = [osd_id for osd_id, latency in values.items() if latency > baseline * SHARED_RATIO]
        if (
            len(slow) > 1
            and all(osd_hosts.get(osd_id) for osd_id in slow)
            and len({osd_hosts[osd_id] for osd_id in slow}) == 1
        ):
            result["risk"] += 30
            result["messages"].append(
                f"Più OSD lenti sullo stesso host ({', '.join('osd.' + i for i in sorted(slow))}) "
                "— possibile bottleneck condiviso (R2)"
            )
            result["suggestions"].append(
                "Verificare rete, controller e carico dell'host prima di sostituire i dischi"
            )

        models = {
            as_dict(metadata.get(osd_id)).get("device_model")
            for osd_id in values
            if as_dict(metadata.get(osd_id)).get("device_model")
        }
        if len(models) > 1:
            result["messages"].append(
                f"Classe '{device_class}' con modelli di disco eterogenei: {', '.join(sorted(models))}"
            )

    # Fase 2: secondo campione di osd_perf. La differenza tra due punti
    # distingue un picco transitorio da un degrado progressivo, senza
    # trasformare un singolo campione in una diagnosi certa.
    second = _latencies(data, "osd_perf_sample2")
    if second:
        manifest = as_dict(data.get("manifest"))
        interval = manifest.get("sample_interval_seconds", "?")
        compared = [i for i in outlier_baselines if i in second]
        worsening = [i for i in compared if second[i] > latencies[i]]
        improving = [i for i in compared if second[i] < latencies[i]]
        result["messages"].append(
            f"Doppio campione osd_perf (intervallo {interval}s): {len(compared)} outlier confrontati"
        )
        if worsening:
            result["risk"] += 15
            result["messages"].append(
                "Outlier in peggioramento tra i due campioni: " + ", ".join("osd." + i for i in sorted(worsening))
            )
        if improving:
            result["messages"].append("Outlier non in crescita tra i due campioni: possibile picco transitorio (R3)")

    if result["risk"] == 0:
        result["messages"].append("Nessun outlier di latenza rilevante per device class")

    result["signals"]["outlier_osds"] = sorted(set(result["signals"]["outlier_osds"]))
    result["risk"] = min(result["risk"], 100)
    return result
