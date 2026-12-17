def analyze(data):

    result = {"name": "BALANCER", "risk": 0, "messages": [], "suggestions": []}

    balancer_raw = data.get("balancer", {})
    balancer = balancer_raw if isinstance(balancer_raw, dict) else {}

    # balancer.json può essere {} se il comando non è disponibile
    if not balancer:
        result["messages"].append("Dati balancer non disponibili (impossibile verificare lo stato)")
        return result

    active = balancer.get("active", False)
    mode = balancer.get("mode", "unknown")

    if not active:
        result["risk"] += 10
        result["messages"].append("Balancer non attivo")
        result["suggestions"].append("Attivare: ceph balancer on")
    else:
        result["messages"].append(f"Balancer attivo (mode: {mode})")

    return result
