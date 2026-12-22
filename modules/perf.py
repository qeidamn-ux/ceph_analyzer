from ._common import latency_limits, osd_classes


def _as_ms(value):
    """Converte una latenza in millisecondi in modo difensivo (M4/B1)."""
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    return None


def analyze(data):
    result = {"name": "PERFORMANCE", "risk": 0, "messages": [], "suggestions": []}

    # Navigazione corretta nella struttura JSON (data -> osd_perf -> osdstats -> osd_perf_infos)
    osd_perf_raw = data.get("osd_perf", {})
    osd_perf_wrapper = osd_perf_raw if isinstance(osd_perf_raw, dict) else {}
    stats_wrapper_raw = osd_perf_wrapper.get("osdstats", {})
    stats_wrapper = stats_wrapper_raw if isinstance(stats_wrapper_raw, dict) else {}
    osd_stats_raw = stats_wrapper.get("osd_perf_infos", [])
    osd_stats = osd_stats_raw if isinstance(osd_stats_raw, list) else []

    # Se la lista è vuota, significa che non stiamo leggendo i dati correttamente o il file è vuoto
    if not osd_stats:
        result["messages"].append("Nessun dato di performance OSD trovato (dati non disponibili)")
        return result

    classes = osd_classes(data)
    high_latency_count = 0
    invalid_count = 0
    total_osds = len(osd_stats)

    for osd in osd_stats:
        if not isinstance(osd, dict):
            invalid_count += 1
            continue
        osd_id = osd.get("id", "??")
        perf_raw = osd.get("perf_stats", {})
        perf = perf_raw if isinstance(perf_raw, dict) else {}

        # Con BlueStore commit e apply sono la stessa misura: tempo medio perche'
        # una scrittura sia persistente sul disco.
        commit_lat = _as_ms(perf.get("commit_latency_ms", 0))
        apply_lat = _as_ms(perf.get("apply_latency_ms", 0))

        if commit_lat is None or apply_lat is None:
            invalid_count += 1
            result["messages"].append(f"Dati di latenza non disponibili per OSD.{osd_id}")
            continue

        latency = max(commit_lat, apply_lat)
        device_class = classes.get(str(osd_id))
        warning, critical = latency_limits(device_class)
        if latency > warning:
            high_latency_count += 1
            severity = "CRITICO" if latency > critical else "WARNING"

            result["risk"] += 20 if severity == "CRITICO" else 10
            result["messages"].append(
                f"{severity}: OSD.{osd_id} latenza {latency:g} ms "
                f"(classe {device_class or 'non nota'}: attenzione {warning} ms, critica {critical} ms)"
            )

    # Il rischio non deve crescere senza limite con il numero di OSD: il
    # quadro cluster-wide e' gia' coperto da HEALTH e BLUESTORE SLOW OPS.
    result["risk"] = min(result["risk"], 60)

    # Se non ci sono problemi, stampiamo lo stato nominale
    if high_latency_count == 0:
        result["messages"].append(f"Analizzati {total_osds} OSD: latenze nominali per la loro classe")
    else:
        # Suggerimenti in base ai riscontri
        result["suggestions"].append("Verificare lo stato dei dischi fisici con smartctl")
        result["suggestions"].append("Controllare eventuali errori nei log del kernel (dmesg)")
        result["suggestions"].append("Monitorare il carico della CPU e l'utilizzo della memoria sui nodi OSD")
        result["suggestions"].append("Verificare se le latenze coincidono con recovery/backfill in corso (transitorio)")

    if invalid_count:
        result["messages"].append(f"{invalid_count} voci con dati di latenza non disponibili")

    # Limitazione del rischio massimo a 100
    result["risk"] = min(result["risk"], 100)

    return result
