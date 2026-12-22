from ._common import new_crashes


def analyze(data):
    result = {"name": "CRASH", "risk": 0, "messages": [], "suggestions": []}

    if "crash" not in data:
        result["risk"] = 25
        result["messages"].append("Dati crash non disponibili (chiave 'crash' assente)")
        result["suggestions"].append("Verificare la raccolta di crash.json")
        return result

    crashes = data.get("crash", [])
    if not isinstance(crashes, list):
        result["risk"] = 25
        result["messages"].append("Dati crash non disponibili (formato inatteso)")
        result["suggestions"].append("Verificare il contenuto di crash.json")
        return result

    recent = new_crashes(crashes)
    if recent:
        entities = sorted({str(entry.get("entity_name", "?")) for entry in recent})
        result["risk"] += 20
        result["messages"].append(f"Rilevati {len(recent)} crash report non archiviati: {', '.join(entities[:10])}")
        result["suggestions"].append(
            "Leggere la causa con 'ceph crash info <id>'; archiviare ('ceph crash archive <id>') solo dopo l'analisi"
        )
    elif crashes:
        result["messages"].append(f"Nessun crash da esaminare ({len(crashes)} gia' archiviati)")
    else:
        # Il loader usa [] sia per "nessun crash" sia per file mancante:
        # non dichiarare un falso "tutto bene" senza questa precisazione.
        result["messages"].append(
            "Nessun crash rilevato nei dati raccolti (dati non disponibili se crash.json non e' stato generato)"
        )

    return result
