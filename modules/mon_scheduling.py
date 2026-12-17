"""
modules/mon_scheduling.py
----------------------------
Rileva pod di daemon mon (e in generale Ceph) bloccati in stato Pending
per problemi di scheduling Kubernetes — nodo cordonato (SchedulingDisabled),
taint incompatibili, node affinity/selector che non corrisponde a nessun
nodo disponibile.

PERCHE' QUESTO MODULO ESISTE (lezione da caso reale, agosto 2026):
Il modulo mon.py esistente rileva correttamente "quorum incompleto" da
mon_dump.json (dati lato Ceph), ma non ha visibilita' sul PERCHE' un mon
sia down. Un caso reale ha mostrato un mon.a in Pending da 43 giorni
(12.426 tentativi di scheduling falliti) perche' pinnato via node
selector a un nodo specifico che era stato cordonato — un problema
strutturale di lunga data, non un evento transitorio, che nessun modulo
esistente poteva rilevare perche' nessuno raccoglieva dati sullo stato
dei nodi Kubernetes o sui pod dei daemon mon.

Facts-only: si attiva solo se sono presenti dati pod raccolti dal
collector per i daemon mon (mon_pods_k8s) e stato nodi (nodes_k8s).
"""


def _as_dict(value):
    return value if isinstance(value, dict) else {}


def _as_list(value):
    return value if isinstance(value, list) else []


def _node_status_map(nodes_k8s):
    """Ritorna {nome_nodo: {'ready': bool, 'schedulable': bool}} da un
    dump 'kubectl get nodes -o json'."""
    result = {}
    nodes = _as_dict(nodes_k8s)
    for node in _as_list(nodes.get("items", [])):
        if not isinstance(node, dict):
            continue
        metadata = _as_dict(node.get("metadata", {}))
        name = metadata.get("name", "")
        status = _as_dict(node.get("status", {}))
        spec = _as_dict(node.get("spec", {}))
        conditions = _as_list(status.get("conditions", []))
        ready = any(isinstance(c, dict) and c.get("type") == "Ready" and c.get("status") == "True" for c in conditions)
        schedulable = not spec.get("unschedulable", False)
        result[name] = {"ready": ready, "schedulable": schedulable}
    return result


def _pinned_hostname(spec):
    """Estrae il nodo su cui il pod e' pinnato (M2).

    Rook puo' usare nodeSelector, ma anche required nodeAffinity con
    matchExpressions/matchFields su 'kubernetes.io/hostname'.
    """
    spec = _as_dict(spec)
    node_selector = _as_dict(spec.get("nodeSelector", {}))
    pinned = node_selector.get("kubernetes.io/hostname")
    if isinstance(pinned, str) and pinned:
        return pinned

    affinity = _as_dict(spec.get("affinity", {}))
    node_affinity = _as_dict(affinity.get("nodeAffinity", {}))
    required = _as_dict(node_affinity.get("requiredDuringSchedulingIgnoredDuringExecution", {}))
    for term in _as_list(required.get("nodeSelectorTerms", [])):
        term = _as_dict(term)
        for key in ("matchExpressions", "matchFields"):
            for expression in _as_list(term.get(key, [])):
                expression = _as_dict(expression)
                if expression.get("key") not in ("kubernetes.io/hostname", "metadata.name"):
                    continue
                values = _as_list(expression.get("values", []))
                if len(values) == 1 and isinstance(values[0], str) and values[0]:
                    return values[0]
    return None


def analyze(data):
    result = {
        "name": "MON SCHEDULING (Kubernetes)",
        "risk": 0,
        "messages": [],
        "suggestions": [],
    }

    mon_pods = _as_dict(data.get("mon_pods_k8s", {}))
    nodes_k8s = _as_dict(data.get("nodes_k8s", {}))

    if not mon_pods.get("items"):
        result["messages"].append(
            "Dati pod Kubernetes per i daemon mon non disponibili "
            "(facts-only, skip). Applicabile solo a cluster rook-ceph con "
            "kubectl raggiungibile dal collector."
        )
        return result

    node_status = _node_status_map(nodes_k8s) if nodes_k8s else {}
    any_issue = False

    for pod in _as_list(mon_pods.get("items", [])):
        if not isinstance(pod, dict):
            continue
        metadata = _as_dict(pod.get("metadata", {}))
        name = metadata.get("name", "unknown")
        status = _as_dict(pod.get("status", {}))
        spec = _as_dict(pod.get("spec", {}))
        phase = status.get("phase", "")

        if phase != "Pending":
            continue

        # M2: con spec.nodeName il pod e' gia' stato schedulato: una
        # eventuale attesa e' ImagePullBackOff/volume mount/container, non
        # un problema di scheduling.
        if spec.get("nodeName"):
            result["messages"].append(
                f"[{name}] Pending ma gia' assegnato al nodo "
                f"'{spec.get('nodeName')}' — non e' un problema di scheduling; "
                f"verificare immagini/volumi se il pod non parte"
            )
            continue

        any_issue = True

        pinned_node = _pinned_hostname(spec)
        node_info = node_status.get(pinned_node) if pinned_node else None

        if pinned_node and node_info and not node_info["schedulable"]:
            result["risk"] = max(result["risk"], 70)
            result["messages"].append(
                f"[{name}] Pending — pinnato al nodo '{pinned_node}' che "
                f"e' cordonato (SchedulingDisabled). Il pod non potra' mai "
                f"partire finche' il nodo resta cordonato o il pinning "
                f"viene rimosso."
            )
            result["suggestions"].append(
                f"[{name}] Verificare se il cordon su '{pinned_node}' e' "
                f"intenzionale (manutenzione in corso) o dimenticato: "
                f"kubectl uncordon {pinned_node} — oppure, se il nodo va "
                f"escluso permanentemente, rimuovere il pinning "
                f"aggiornando il node selector / node affinity del daemon."
            )
        elif pinned_node and node_info and not node_info["ready"]:
            result["risk"] = max(result["risk"], 70)
            result["messages"].append(
                f"[{name}] Pending — pinnato al nodo '{pinned_node}' che non risulta Ready. Verificare stato del nodo."
            )
            result["suggestions"].append(f"[{name}] kubectl describe node {pinned_node}")
        else:
            result["risk"] = max(result["risk"], 40)
            result["messages"].append(
                f"[{name}] Pending — causa non determinabile dai soli dati "
                f"raccolti (nodo pinnato: {pinned_node or 'nessuno'}). "
                f"Verificare manualmente: kubectl describe pod {name}"
            )
            result["suggestions"].append(
                f"[{name}] kubectl describe pod {name} — cercare eventi 'FailedScheduling' per la causa esatta"
            )

    if not any_issue:
        result["messages"].append("Nessun pod mon bloccato in fase di scheduling rilevato")

    result["risk"] = min(result["risk"], 100)
    return result
