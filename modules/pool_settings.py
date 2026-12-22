"""Impostazioni per pool raccolte con 'ceph osd pool get <pool> all'.

Consuma pool_settings_*.json (Fase 2): completa pool.py e capacity.py
verificando scrub, coerenza pg_num/pgp_num e coerenza con pool_detail.
"""

from ._common import as_dict, as_list, as_number, pool_scrub_flags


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
        cfg = payload

        pg_num = int(as_number(cfg.get("pg_num")))
        pgp_num = int(as_number(cfg.get("pgp_num")))
        if pg_num and pgp_num and pgp_num < pg_num:
            # Da Nautilus pgp_num insegue pg_num a piccoli passi: conta solo se
            # anche l'obiettivo (pg_placement_num_target) e' rimasto indietro.
            target = as_number(as_dict(declared.get(name)).get("pg_placement_num_target"))
            if target >= pg_num:
                result["messages"].append(f"Pool '{name}': divisione dei PG in corso ({pgp_num} -> {pg_num})")
            else:
                result["risk"] += 15
                result["messages"].append(f"Pool '{name}': pgp_num ({pgp_num}) inferiore a pg_num ({pg_num})")
                result["suggestions"].append(f"Allineare pgp_num a pg_num sul pool {name} per usare i nuovi PG")

        for flag in pool_scrub_flags(cfg):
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
