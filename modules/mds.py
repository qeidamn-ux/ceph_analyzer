def analyze(data):
    result = {"name": "MDS", "risk": 0, "messages": [], "suggestions": []}
    mds_stat = data.get("mds_stat", {})

    # mds_stat vuoto/assente significa "comando non raccolto", non
    # "cluster senza MDS": in quel caso il modulo degrada esplicitamente.
    if not isinstance(mds_stat, dict) or not mds_stat:
        result["messages"].append(
            "Dati mds_stat non disponibili: impossibile contare i daemon MDS "
            "(non interpretare come 'nessun MDS attivo')."
        )
        return result

    fsmap = mds_stat.get("fsmap", {})
    if not isinstance(fsmap, dict) or "filesystems" not in fsmap:
        result["messages"].append("Struttura mds_stat/fsmap non valida o incompleta: conteggio MDS non effettuato.")
        return result

    filesystems = fsmap.get("filesystems", [])
    if not isinstance(filesystems, list):
        result["messages"].append("Elenco filesystem in mds_stat non valido: conteggio MDS non effettuato.")
        return result

    if not filesystems:
        result["messages"].append(
            "Nessun filesystem riportato da mds_stat: verificare se CephFS e' "
            "configurato (non un errore MDS di per se')."
        )
        return result

    active_count = 0
    standby_replay_count = 0
    unverified_count = 0

    for fs in filesystems:
        if not isinstance(fs, dict):
            continue
        mdsmap = fs.get("mdsmap", {})
        if not isinstance(mdsmap, dict):
            continue

        up_dict = mdsmap.get("up", {})
        up_dict = up_dict if isinstance(up_dict, dict) else {}

        # 'up' mappa mds_<rank> -> gid; 'info' contiene gid_<gid> -> stato
        # reale. Senza info non e' possibile distinguere uno standby-replay
        # assegnato al rank da un MDS up:active: usiamo il conteggio 'up' ma
        # lo segnaliamo come non verificato.
        info = mdsmap.get("info", {})
        info = info if isinstance(info, dict) else {}
        if info:
            for gid in up_dict.values():
                daemon = info.get(f"gid_{gid}")
                if isinstance(daemon, dict) and daemon.get("state") == "up:active":
                    active_count += 1
                elif not isinstance(daemon, dict):
                    unverified_count += 1

            # Un MDS in standby-replay e' assegnato a questo specifico
            # filesystem/rank e NON compare in fsmap.standbys (quella lista
            # contiene solo gli standby globali, non ancora assegnati a
            # nessun fs). Va contato leggendo lo stato di ogni demone in
            # mdsmap.info.
            for daemon in info.values():
                if isinstance(daemon, dict) and daemon.get("state") == "up:standby-replay":
                    standby_replay_count += 1
        else:
            active_count += len(up_dict)
            unverified_count += len(up_dict)

    # Standby "globali" (non assegnati a nessun filesystem)
    standby_list = fsmap.get("standbys", [])
    global_standby_count = len(standby_list) if isinstance(standby_list, list) else 0

    total_standby_count = standby_replay_count + global_standby_count

    if unverified_count:
        result["messages"].append(
            f"Nota: {unverified_count} voci in 'up' non verificabili tramite 'info': conteggio degli attivi prudente."
        )

    if active_count == 0:
        result["risk"] += 60
        result["messages"].append("ERRORE: Nessun demone MDS attivo trovato nei dati mds_stat disponibili")
    else:
        detail = f"MDS: {active_count} attivi, {total_standby_count} standby"
        if standby_replay_count:
            detail += f" ({standby_replay_count} standby-replay, {global_standby_count} standby globali)"
        result["messages"].append(detail)

        if total_standby_count == 0:
            result["risk"] += 20
            result["messages"].append("Rischio: Nessun MDS di standby disponibile")
            result["suggestions"].append("Aggiungere un nodo MDS per garantire l'Alta Affidabilita (HA)")

    return result
