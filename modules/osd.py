def analyze(data):
    result = {"name": "OSD", "risk": 0, "messages": [], "suggestions": []}

    # Navigazione nella struttura di osd_dump
    osd_dump_raw = data.get("osd_dump", {})
    osd_dump = osd_dump_raw if isinstance(osd_dump_raw, dict) else {}
    osds_raw = osd_dump.get("osds", [])
    osds = osds_raw if isinstance(osds_raw, list) else []

    if not osds:
        result["risk"] = 25
        result["messages"].append("Dati OSD non disponibili (osd_dump.json assente o vuoto)")
        result["suggestions"].append("Verificare la raccolta di osd_dump.json")
        return result

    total = len(osds)
    down_osds = []
    out_osds = []

    for osd in osds:
        if not isinstance(osd, dict):
            continue
        osd_id = osd.get("osd")
        up = osd.get("up", 0)
        in_cluster = osd.get("in", 0)
        label = f"osd.{osd_id}" if isinstance(osd_id, int) else "osd.?"

        if up == 0:
            down_osds.append(label)
        if in_cluster == 0:
            out_osds.append(label)

    # Reporting dei risultati
    if not down_osds and not out_osds:
        result["messages"].append(f"Tutti i {total} OSD sono attivi (UP) e integrati (IN)")
    else:
        if down_osds:
            result["messages"].append(f"CRITICO: OSD DOWN: {', '.join(down_osds)}")
            result["risk"] += 40
        if out_osds:
            result["messages"].append(f"WARNING: OSD OUT: {', '.join(out_osds)}")
            result["risk"] += 20

        result["suggestions"].append("Verificare con 'ceph osd tree' la gerarchia degli errori")
        result["suggestions"].append("Controllare la connettività di rete dei nodi con OSD down")

    result["risk"] = min(result["risk"], 100)
    return result
