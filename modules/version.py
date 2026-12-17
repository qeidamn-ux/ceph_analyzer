def _short_version(version_str):
    """Estrae release/versione senza assumere un formato rigido (B1/A4)."""
    if not isinstance(version_str, str) or not version_str:
        return "unknown"
    lowered = version_str.lower()
    for release in ("squid", "reef", "quincy", "pacific", "octopus"):
        if release in lowered:
            return release.capitalize()
    parts = version_str.split()
    if len(parts) > 2:
        return parts[2]
    return version_str


def analyze(data):
    result = {"name": "VERSION", "risk": 0, "messages": [], "suggestions": []}

    v_data_raw = data.get("versions", {})
    v_data = v_data_raw if isinstance(v_data_raw, dict) else {}
    overall_raw = v_data.get("overall", {})
    overall = overall_raw if isinstance(overall_raw, dict) else {}

    if not overall:
        result["messages"].append("Versione non rilevata (dati non disponibili)")
        result["suggestions"].append("Verificare la raccolta di versions.json")
        return result

    version_strings = [v for v in overall if isinstance(v, str) and v]
    if not version_strings:
        result["messages"].append("Versione non rilevata (dati non disponibili)")
        return result

    short_versions = sorted({_short_version(v) for v in version_strings})
    if len(short_versions) == 1:
        result["messages"].append(f"Versione Cluster: {short_versions[0]}")
    else:
        result["risk"] = 30
        result["messages"].append("Versioni miste rilevate: " + ", ".join(short_versions))
        result["suggestions"].append("Verificare lo stato dell'upgrade: versioni miste non sono supportate a regime")

    return result
