def analyze(data):
    result = {"name": "MON", "risk": 0, "messages": [], "suggestions": []}

    # Il tuo script salva mon_dump.json
    mon_dump_raw = data.get("mon_dump", {})
    mon_dump = mon_dump_raw if isinstance(mon_dump_raw, dict) else {}
    mons_raw = mon_dump.get("mons", [])
    mons = mons_raw if isinstance(mons_raw, list) else []
    quorum_raw = mon_dump.get("quorum", [])
    quorum = quorum_raw if isinstance(quorum_raw, list) else []

    if not mons:
        result["risk"] = 25
        result["messages"].append("Dati monitor non trovati (mon_dump.json non disponibile)")
        result["suggestions"].append("Verificare la raccolta di mon_dump.json")
        return result

    result["messages"].append(f"Monitor nel cluster: {len(mons)}")

    if not quorum:
        result["risk"] = 25
        result["messages"].append("Quorum non disponibile (dati non disponibili)")
        result["suggestions"].append("Verificare il contenuto di mon_dump.json")
        return result

    # Il quorum richiede la maggioranza, non l'unanimita': su 5 mon,
    # 3/5 e' uno stato sano.
    required = len(mons) // 2 + 1
    quorum_set = {q for q in quorum if isinstance(q, int) and not isinstance(q, bool)}

    out_of_quorum = []
    for m in mons:
        if not isinstance(m, dict):
            continue
        rank = m.get("rank")
        if rank not in quorum_set:
            name = m.get("name", f"mon.{rank}")
            out_of_quorum.append(str(name))

    if len(quorum_set) < required:
        result["risk"] += 50
        result["messages"].append(f"ATTENZIONE: Quorum incompleto ({len(quorum_set)}/{len(mons)}, servono {required})")
        if out_of_quorum:
            result["messages"].append("Monitor fuori quorum: " + ", ".join(out_of_quorum))
        result["suggestions"].append("Verificare connettività o demoni mon sui nodi offline")
    else:
        if out_of_quorum:
            result["messages"].append(
                f"Quorum valido ({len(quorum_set)}/{len(mons)}); fuori quorum: {', '.join(out_of_quorum)}"
            )
        else:
            result["messages"].append("Tutti i monitor sono in quorum")

    return result
