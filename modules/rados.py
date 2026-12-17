def _as_number(value):
    """Converte in float un valore numerico proveniente dal JSON Ceph."""
    if isinstance(value, bool):
        return 0.0
    if isinstance(value, (int, float)):
        return float(value)
    return 0.0


def analyze(data):
    result = {"name": "RADOS", "risk": 0, "messages": [], "suggestions": []}

    # Usiamo osd_df.json che viene raccolto dal tuo script
    osd_df_raw = data.get("osd_df", {})
    osd_df = osd_df_raw if isinstance(osd_df_raw, dict) else {}
    summary_raw = osd_df.get("summary", {})
    summary = summary_raw if isinstance(summary_raw, dict) else {}

    total_cap = _as_number(summary.get("total_kb", 0)) / (1024 * 1024)  # Conversione in GiB
    total_used = _as_number(summary.get("total_kb_used", 0)) / (1024 * 1024)

    if total_cap > 0:
        utilization = (total_used / total_cap) * 100
        result["messages"].append(f"Capacità Totale Raw: {total_cap / 1024:.2f} TiB")
        result["messages"].append(f"Utilizzo Raw: {utilization:.1f}%")

        if utilization > 80:
            result["risk"] += 40
            result["messages"].append("Avviso: Saturazione spazio OSD elevata")
            result["suggestions"].append("Verificare la capacità dei pool e prevedere espansione o pulizia")
    else:
        result["messages"].append("Dati capacità non disponibili (dati non disponibili)")

    # M3: l'utilizzo medio cluster-wide può nascondere un singolo OSD
    # nearfull/full. 'ceph osd df -f json' espone per-nodo kb/kb_used.
    nodes_raw = osd_df.get("nodes", [])
    nodes = nodes_raw if isinstance(nodes_raw, list) else []
    nearfull = []
    full = []
    for node in nodes:
        if not isinstance(node, dict):
            continue
        node_id = node.get("id")
        is_osd = node.get("type") == "osd" or (
            isinstance(node_id, int) and not isinstance(node_id, bool) and node_id >= 0
        )
        if not is_osd:
            continue
        kb = _as_number(node.get("kb", 0))
        if kb <= 0:
            continue
        used = _as_number(node.get("kb_used", 0))
        used_pct = (used / kb) * 100
        label = f"osd.{node_id}" if isinstance(node_id, int) else str(node.get("name", "?"))
        if used_pct > 95:
            full.append((used_pct, label))
        elif used_pct > 85:
            nearfull.append((used_pct, label))

    if full:
        full.sort(reverse=True)
        result["risk"] += 40
        result["messages"].append(
            "CRITICO: OSD full/prossimi al full: " + ", ".join(f"{label} {pct:.1f}%" for pct, label in full[:10])
        )
        result["suggestions"].append("Verificare 'ceph osd df tree' e liberare spazio sugli OSD critici")
    if nearfull:
        nearfull.sort(reverse=True)
        result["risk"] += 20
        result["messages"].append(
            "WARNING: OSD nearfull: " + ", ".join(f"{label} {pct:.1f}%" for pct, label in nearfull[:10])
        )
        result["suggestions"].append("Monitorare la capacità dei singoli OSD (soglia nearfull 85%)")

    result["risk"] = min(result["risk"], 100)
    return result
