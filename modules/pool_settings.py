"""Impostazioni per pool raccolte con 'ceph osd pool get <pool> all'.

Consuma pool_settings_*.json (Fase 2): completa pool.py e capacity.py
verificando scrub, coerenza pg_num/pgp_num e coerenza con pool_detail.
"""

from ._common import as_dict, as_list, as_number

TRUE_VALUES = {"1", "true", "yes", "on"}


def _truthy(value):
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return value.strip().lower() in TRUE_VALUES
    return as_number(value) != 0


def _settings(payload):
    for key in ("settings", "pool_settings", "values"):
        nested = payload.get(key)
        if isinstance(nested, dict):
            return nested
    return payload


def analyze(data):
    result = {
        "name": "POOL SETTINGS / SCRUB",
        "risk": 0,
        "messages": [],
        "suggestions": [],
    }

    settings = data.get("pool_settings_by_pool")
    settings = settings if isinstance(settings, dict) else {}
    if not settings:
        result["messages"].append("Impostazioni pool non disponibili (pool_settings_*.json assenti)")
        return result

    declared = {}
    for pool in as_list(data.get("pool_detail")):
        if isinstance(pool, dict):
            name = pool.get("pool_name", pool.get("name"))
            if isinstance(name, str):
                declared[name] = pool

    for file_key, payload in sorted(settings.items()):
        payload = as_dict(payload)
        name = payload.get("pool_name", file_key)
        name = str(name)
        cfg = _settings(payload)

        pg_num = int(as_number(cfg.get("pg_num")))
        pgp_num = int(as_number(cfg.get("pgp_num")))
        if pg_num and pgp_num and pgp_num < pg_num:
            result["risk"] += 15
            result["messages"].append(f"Pool '{name}': pgp_num ({pgp_num}) inferiore a pg_num ({pg_num})")
            result["suggestions"].append(f"Allineare pgp_num a pg_num sul pool {name} per usare i nuovi PG")

        for flag in ("noscrub", "nodeep_scrub"):
            if _truthy(cfg.get(flag)):
                result["risk"] += 20
                result["messages"].append(f"Pool '{name}': {flag} attivo (scrub disattivato)")
                result["suggestions"].append(f"Verificare perche' lo scrub e' disattivato sul pool {name}")

        profile = cfg.get("erasure_code_profile")
        if isinstance(profile, str) and profile and profile != "default":
            result["messages"].append(f"Pool '{name}': profilo EC '{profile}'")

        other = declared.get(name)
        if isinstance(other, dict):
            for field in ("size", "min_size"):
                if field not in cfg or field not in other:
                    continue
                if int(as_number(cfg[field])) != int(as_number(other[field])):
                    result["risk"] += 25
                    result["messages"].append(f"Pool '{name}': {field} incoerente tra pool_settings e pool_detail")
                    result["suggestions"].append("Verificare quale configurazione e' effettiva sul cluster")
                    break

    if result["risk"] == 0:
        result["messages"].append("Nessuna anomalia nelle impostazioni dei pool")

    result["risk"] = min(result["risk"], 100)
    return result
