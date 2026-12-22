import os


def _extract_config_entries(raw):
    """Estrae le voci da 'ceph config dump -f json' (Reef/Squid).

    Il comando emette un oggetto {"config": [ ... ]}; le voci contengono
    'section', 'name', 'value' e 'level'. Il campo 'source' appartiene a
    'ceph config show', non a 'config dump': per questo viene gestito solo
    se presente, per compatibilità con raccolte diverse.
    """
    if isinstance(raw, dict):
        entries = raw.get("config", [])
        return entries if isinstance(entries, list) else []
    if isinstance(raw, list):
        return raw
    return []


def _is_override(entry):
    if not isinstance(entry, dict):
        return False
    source = entry.get("source")
    if isinstance(source, str):
        return source.lower() == "override"
    # In 'config dump' ogni voce presente è un valore impostato nel DB dei
    # monitor, quindi un override rispetto ai default compilati.
    return isinstance(entry.get("name"), str) and "value" in entry and isinstance(entry.get("section"), str)


# Scritti da 'cephadm bootstrap' o dall'orchestratore: non sono override manuali.
EXPECTED_NAMES = {
    "container_image",
    "public_network",
    "cluster_network",
    "auth_allow_insecure_global_id_reclaim",
    "osd_memory_target_autotune",
    # scritti da cephadm per ogni servizio MDS e RGW (cephadmservice.py)
    "mds_join_fs",
    "rgw_frontends",
    "rgw_realm",
    "rgw_zonegroup",
    "rgw_zone",
}
EXPECTED_PREFIXES = ("mgr/",)


def _site_expected():
    """Chiavi attese per scelta del sito (es. osd_memory_target fissato dal deploy).

    Una per riga in config_attesi.txt accanto ad analyze.py (o nel file indicato
    da CEPH_ANALYZER_CONFIG_ATTESI); righe vuote e '#' ignorate.
    """
    path = os.environ.get("CEPH_ANALYZER_CONFIG_ATTESI") or os.path.join(
        os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "config_attesi.txt"
    )
    try:
        with open(path, encoding="utf-8") as handle:
            return {line.split("#", 1)[0].strip() for line in handle if line.split("#", 1)[0].strip()}
    except OSError:
        return set()


def _autotuned_memory(configs):
    """True se cephadm regola da solo osd_memory_target, host per host."""
    return any(
        isinstance(c, dict) and c.get("name") == "osd_memory_target_autotune" and str(c.get("value")).lower() == "true"
        for c in configs
    )


def _is_expected(entry, site=frozenset(), autotuned=False):
    if not isinstance(entry, dict):
        return False
    name = entry.get("name")
    if not isinstance(name, str):
        return False
    if name == "osd_memory_target" and autotuned and str(entry.get("mask", "")).startswith("host:"):
        return True
    return name in EXPECTED_NAMES or name in site or name.startswith(EXPECTED_PREFIXES)


def analyze(data):
    result = {"name": "CONFIG", "risk": 0, "messages": [], "suggestions": []}

    configs = _extract_config_entries(data.get("config_dump", []))

    if not configs:
        result["risk"] = 25
        result["messages"].append("Dati config dump non disponibili")
        result["suggestions"].append("Verificare la raccolta di config_dump.json")
        return result

    # Cerchiamo parametri con sorgente 'override' (quelli cambiati a runtime).
    # Le chiavi che cephadm scrive da solo (bootstrap, orchestratore, moduli
    # mgr) sono presenti su OGNI cluster cephadm: contarle come override dava
    # un rischio 10 permanente (score massimo 90 su un cluster sano).
    site = _site_expected()
    autotuned = _autotuned_memory(configs)
    expected = [c for c in configs if _is_expected(c, site, autotuned)]
    overrides = [c for c in configs if _is_override(c) and not _is_expected(c, site, autotuned)]
    if expected:
        result["messages"].append(
            f"{len(expected)} parametri attesi da cephadm/bootstrap o config_attesi.txt (non contati come override)"
        )

    if overrides:
        result["risk"] += 10
        result["messages"].append(f"Rilevati {len(overrides)} parametri in override")
        names = [c.get("name") for c in overrides if isinstance(c, dict) and c.get("name")]
        if names:
            result["messages"].append("Parametri in override: " + ", ".join(str(n) for n in names[:10]))
        result["suggestions"].append("Verificare se gli override sono necessari o vanno resi permanenti")
    else:
        result["messages"].append("Configurazione centralizzata coerente")

    return result
