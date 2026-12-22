def analyze(data):
    result = {"name": "CSI CephFS", "risk": 0, "messages": [], "suggestions": []}
    auth_data = data.get("auth", {})  # Il loader carica auth.json come dict

    # Formato Ceph: {"auth_dump": [...]}. La lista diretta e' solo
    # compatibilita' con snapshot prodotti da versioni precedenti.
    if isinstance(auth_data, dict):
        entries = auth_data.get("auth_dump", [])
    elif isinstance(auth_data, list):
        entries = auth_data
    else:
        entries = []
    if not isinstance(entries, list):
        entries = []

    # Client RBD (block storage) non usano mai MDS: cap mds mancanti su
    # questi e' comportamento CORRETTO, non un problema. Escluderli
    # esplicitamente evita un falso positivo strutturale — questo modulo
    # valuta solo la readiness CSI per CephFS, non per RBD.
    RBD_ONLY_MARKERS = ["csi-rbd", "rbd-node", "rbd-provisioner"]

    found_k8s = False
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        entity = entry.get("entity", "")
        if not isinstance(entity, str):
            entity = str(entity)

        if any(marker in entity for marker in RBD_ONLY_MARKERS):
            # Client RBD: fuori scope per questo modulo, nessun cap mds atteso
            continue

        # Cerchiamo client.admin o utenti k8s/csi (CephFS)
        if any(x in entity for x in ["k8s", "csi", "client.admin"]):
            # client.admin esiste sempre: da solo non e' un utente CSI
            found_k8s = found_k8s or "admin" not in entity
            caps = entry.get("caps", {})
            caps = caps if isinstance(caps, dict) else {}
            mds_cap = caps.get("mds", "")

            if isinstance(mds_cap, str):
                has_allow = "allow" in mds_cap
            elif isinstance(mds_cap, list):
                has_allow = any(isinstance(c, str) and "allow" in c for c in mds_cap)
            else:
                has_allow = None

            if has_allow is False:
                # Se è admin saltiamo il rischio, se è k8s segnaliamo
                if "admin" not in entity:
                    result["risk"] = min(100, result["risk"] + 10)
                    result["messages"].append(f"Cap mds mancanti per {entity}")
            elif has_allow is None:
                result["messages"].append(
                    f"Formato delle cap mds non verificabile per {entity}: "
                    f"controllare manualmente con 'ceph auth get {entity}'"
                )

    fs_present = bool(data.get("fs_ls")) or bool(data.get("mds_perf_dump_by_daemon"))
    csi_users = any(isinstance(e, dict) and any(m in str(e.get("entity", "")) for m in ("k8s", "csi")) for e in entries)
    if not fs_present and not csi_users and not data.get("mds_pods_k8s"):
        # Senza CephFS gli utenti CSI CephFS non servono: client.admin da solo
        # non e' una "configurazione CSI".
        result["messages"].append("Nessun CephFS: verifica utenti CSI CephFS non applicabile")
        return result

    if not entries:
        result["messages"].append(
            "Avviso: dati auth non disponibili (auth.json mancante o vuoto): "
            "impossibile verificare gli utenti CSI/Kubernetes"
        )
    elif not found_k8s:
        result["messages"].append(
            "Nessun utente CSI/Kubernetes trovato negli utenti auth disponibili (verificare nomi e campo 'entity')"
        )
    else:
        result["messages"].append("Configurazione utenti CSI rilevata")

    return result
