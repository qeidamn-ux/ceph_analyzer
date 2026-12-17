def analyze(data):
    result = {"name": "CEPHFS", "risk": 0, "messages": [], "suggestions": []}
    filesystems = data.get("fs_ls", [])

    if not isinstance(filesystems, list) or len(filesystems) == 0:
        result["messages"].append("Nessun CephFS rilevato")
        return result

    names = [f.get("name", "N/A") for f in filesystems if isinstance(f, dict)]
    result["messages"].append(f"Rilevati {len(filesystems)} filesystem: {', '.join(names)}")

    # Analisi mds_stat per verificare gli MDS attivi per ogni FS.
    # Se mds_stat manca (collector non riuscito) NON deve essere letto come
    # "nessun MDS attivo": e' assenza di dati, non un errore del cluster.
    mds_stat = data.get("mds_stat", {})
    if not isinstance(mds_stat, dict) or not mds_stat:
        result["messages"].append(
            "Dati mds_stat non disponibili: impossibile verificare quali filesystem "
            "abbiano MDS attivi (non interpretare come assenza di MDS)."
        )
        return result

    fsmap = mds_stat.get("fsmap", {})
    if not isinstance(fsmap, dict) or "filesystems" not in fsmap:
        result["messages"].append(
            "Struttura mds_stat/fsmap non valida o incompleta: verifica degli MDS "
            "non effettuata (non interpretare come assenza di MDS)."
        )
        return result

    fs_info = fsmap.get("filesystems", [])
    if not isinstance(fs_info, list):
        result["messages"].append("Elenco filesystem in mds_stat non valido: verifica degli MDS non effettuata.")
        return result

    if not fs_info:
        result["messages"].append(
            "Nessun filesystem riportato da mds_stat: verificare la coerenza con "
            "'ceph fs ls' prima di concludere che gli MDS siano assenti."
        )
        return result

    active_fs_count = 0
    unverified_rank_fs = 0
    for fs in fs_info:
        if not isinstance(fs, dict):
            continue
        mdsmap = fs.get("mdsmap", {})
        if not isinstance(mdsmap, dict):
            continue
        up = mdsmap.get("up", {})
        if not isinstance(up, dict) or not up:
            continue

        # In mds_stat 'up' mappa mds_<rank> -> gid, mentre 'info' contiene
        # le voci gid_<gid> con lo stato reale del demone. Contare solo 'up'
        # puo' includere uno standby-replay assegnato al rank.
        info = mdsmap.get("info", {})
        info = info if isinstance(info, dict) else {}
        if info:
            states = []
            for gid in up.values():
                daemon = info.get(f"gid_{gid}")
                if isinstance(daemon, dict):
                    states.append(daemon.get("state") == "up:active")
            if states and all(states):
                active_fs_count += 1
            elif not states:
                active_fs_count += 1
                unverified_rank_fs += 1
        else:
            active_fs_count += 1
            unverified_rank_fs += 1

    if unverified_rank_fs:
        result["messages"].append(
            f"Nota: {unverified_rank_fs} filesystem hanno rank in 'up' ma stato "
            f"per-rank non verificabile da mds_stat; conteggio prudente."
        )

    if active_fs_count < len(filesystems):
        result["risk"] += 40
        result["messages"].append(f"Attenzione: Solo {active_fs_count}/{len(filesystems)} filesystem hanno MDS attivi")
        result["suggestions"].append("Verificare lo stato dei rank con: ceph fs status")

    return result
