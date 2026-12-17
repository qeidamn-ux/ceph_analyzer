"""
modules/mds_pods.py
---------------------
Analizza lo stato dei pod Kubernetes che ospitano i daemon MDS (rook-ceph),
in particolare restart count e motivo dell'ultima terminazione.

Facts-only: si attiva solo se mds_pods_k8s.json e' presente (richiede
kubectl disponibile lato collector e cluster rook-ceph). In assenza del
file il modulo non emette rischio.

NOTE: questo modulo segnala il SINTOMO (OOMKilled, restart frequenti) ma
deliberatamente NON assume la causa. La causa va cercata nel modulo
MDS REPLAY LAG (accumulo journal) o MDS DAMAGE (metadata corrotti) — un
OOMKilled su un MDS puo' avere entrambe le origini, o nessuna delle due
(es. limiti pod semplicemente sottodimensionati per il carico reale).
Il messaggio rimanda esplicitamente agli altri moduli invece di indovinare.
"""


def _restart_count(value):
    """Restituisce un intero, o None se restartCount e' assente/malformato."""
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return int(value)
    if isinstance(value, str):
        try:
            return int(float(value))
        except ValueError:
            return None
    return None


def analyze(data):
    result = {
        "name": "MDS PODS (Kubernetes)",
        "risk": 0,
        "messages": [],
        "suggestions": [],
    }

    k8s = data.get("mds_pods_k8s", {})
    items = k8s.get("items", []) if isinstance(k8s, dict) else []
    if not isinstance(items, list):
        items = []

    if not items:
        result["messages"].append(
            "Dati pod Kubernetes MDS non disponibili (facts-only, skip). "
            "Applicabile solo a cluster rook-ceph con kubectl raggiungibile "
            "dal collector."
        )
        return result

    any_issue = False
    found_mds_status = False

    for pod in items:
        if not isinstance(pod, dict):
            continue
        metadata = pod.get("metadata", {})
        name = metadata.get("name", "unknown") if isinstance(metadata, dict) else "unknown"
        status = pod.get("status", {})
        statuses = status.get("containerStatuses", []) if isinstance(status, dict) else []
        if not isinstance(statuses, list):
            continue

        for cs in statuses:
            if not isinstance(cs, dict) or cs.get("name") != "mds":
                continue
            found_mds_status = True

            restart_count = _restart_count(cs.get("restartCount", 0))
            restart_display = str(restart_count) if restart_count is not None else "non disponibile"
            last_state = cs.get("lastState", {})
            last_state = last_state if isinstance(last_state, dict) else {}
            terminated = last_state.get("terminated", {})
            terminated = terminated if isinstance(terminated, dict) else {}
            reason = terminated.get("reason", "")
            reason = reason if isinstance(reason, str) else ""
            started = terminated.get("startedAt", "")
            started = started if isinstance(started, str) else ""
            finished = terminated.get("finishedAt", "")
            finished = finished if isinstance(finished, str) else ""

            if reason == "OOMKilled":
                any_issue = True
                result["risk"] = max(result["risk"], 75)
                result["messages"].append(
                    f"CRITICO [{name}]: ultimo restart per OOMKilled "
                    f"(restart totali: {restart_display})"
                    + (f", vita processo: {started} -> {finished}" if started else "")
                )
                result["suggestions"].append(
                    f"[{name}] Consultare il modulo MDS REPLAY LAG per verificare "
                    f"se e' un problema di accumulo journal (standby-replay), "
                    f"e il modulo MDS DAMAGE per escludere metadata corrotti "
                    f"come concausa, prima di agire sui limiti di memoria."
                )
            elif restart_count is not None and restart_count > 10:
                any_issue = True
                result["risk"] = max(result["risk"], 40)
                result["messages"].append(
                    f"WARNING [{name}]: {restart_display} restart totali, "
                    f"ultimo motivo noto: {reason or 'non disponibile'}"
                )

    if not found_mds_status:
        result["messages"].append(
            "Nessuno stato container 'mds' trovato nei pod Kubernetes raccolti (analisi non effettuata)."
        )
    elif not any_issue:
        result["messages"].append("Nessun pod MDS con restart critici o OOMKilled rilevati")

    result["risk"] = min(result["risk"], 100)
    return result
