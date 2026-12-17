"""Topologia CRUSH: failure domain, bilanciamento per host, classi e regole.

Consuma i file CRUSH gia' raccolti (crush_*.json, device_class.json,
osd_tree.json) che prima non avevano nessun consumatore.
"""

from ._common import as_dict, as_list

KNOWN_TYPES = {
    "osd",
    "host",
    "chassis",
    "rack",
    "pod",
    "row",
    "datacenter",
    "zone",
    "region",
    "root",
    "room",
    "site",
}


def _nodes(value):
    if isinstance(value, dict):
        return [n for n in as_list(value.get("nodes"), ("nodes",)) if isinstance(n, dict)]
    return [n for n in as_list(value) if isinstance(n, dict)]


def _classes(data):
    raw = data.get("crush_class_ls")
    if isinstance(raw, dict):
        raw = raw.get("classes", [])
    return {str(item) for item in as_list(raw) if isinstance(item, (str, int))}


def _rules(data):
    rules = [r for r in as_list(data.get("crush_rule_dump"), ("rules",)) if isinstance(r, dict)]
    if not rules:
        dump = as_dict(data.get("crush_dump"))
        rules = [r for r in as_list(dump.get("rules"), ("rules",)) if isinstance(r, dict)]
    return rules


def analyze(data):
    result = {
        "name": "CRUSH / TOPOLOGY",
        "risk": 0,
        "messages": [],
        "suggestions": [],
    }

    tree = _nodes(data.get("crush_tree")) or _nodes(data.get("osd_tree"))
    rules = _rules(data)
    classes = _classes(data)

    if not tree and not rules:
        result["messages"].append("Dati CRUSH non disponibili (crush_*.json / osd_tree.json assenti o vuoti)")
        return result

    # Bilanciamento: numero di OSD e peso CRUSH per host.
    # Nel JSON reale di 'osd tree' / 'osd crush tree' gli OSD NON hanno un
    # campo host/parent: l'appartenenza sta nei 'children' del bucket host.
    # Prima tutti gli OSD finivano in "unknown" -> "1 host" sempre.
    owner = {}
    for node in tree:
        if str(node.get("type", "")).lower() == "host":
            for child in as_list(node.get("children")):
                owner[child] = str(node.get("name", "host?"))
    per_host = {}
    weight_host = {}
    for node in tree:
        if str(node.get("type", "")).lower() != "osd":
            continue
        host = node.get("host") or node.get("parent") or owner.get(node.get("id")) or "unknown"
        per_host[str(host)] = per_host.get(str(host), 0) + 1
        weight = node.get("crush_weight")
        if isinstance(weight, (int, float)) and not isinstance(weight, bool):
            weight_host[str(host)] = weight_host.get(str(host), 0.0) + weight

    if per_host:
        counts = list(per_host.values())
        result["messages"].append(f"OSD distribuiti su {len(per_host)} host ({min(counts)}-{max(counts)} per host)")
        if min(counts) and max(counts) / min(counts) > 2:
            result["risk"] += 20
            result["messages"].append("Distribuzione OSD sbilanciata tra gli host")
            result["suggestions"].append("Verificare weighting CRUSH e failure domain prima di reweight")
    if len(weight_host) >= 2:
        weights = sorted(weight_host.items(), key=lambda item: item[1])
        light, heavy = weights[0], weights[-1]
        result["messages"].append(f"Peso CRUSH per host: min {light[0]} {light[1]:.2f}, max {heavy[0]} {heavy[1]:.2f}")
        # Con failure domain host e size=3 lo spazio utile e' limitato dagli
        # host piu' leggeri: segnala solo squilibri marcati.
        if light[1] > 0 and heavy[1] / light[1] > 2:
            result["risk"] += 10
            result["messages"].append("Peso CRUSH molto diverso tra host (rapporto > 2)")
            result["suggestions"].append(
                f"Valutare dischi aggiuntivi su {light[0]}: con failure domain host vince l'host piu' piccolo"
            )

    # Failure domain dedotto dalle regole di replica.
    domains = set()
    for rule in rules:
        for step in as_list(rule.get("steps"), ("steps",)):
            if not isinstance(step, dict):
                continue
            step_type = step.get("type")
            if isinstance(step_type, str) and step_type not in KNOWN_TYPES:
                continue
            if isinstance(step_type, str) and step_type != "osd":
                domains.add(step_type)
    if domains:
        result["messages"].append("Failure domain rilevato: " + ", ".join(sorted(domains)))
    elif rules:
        result["messages"].append("Failure domain non rilevabile dalle regole CRUSH")

    # Una regole che usa una classe non presente e' una configurazione rotta.
    for rule in rules:
        name = str(rule.get("name", "rule"))
        for step in as_list(rule.get("steps"), ("steps",)):
            if not isinstance(step, dict):
                continue
            step_type = step.get("type")
            if not isinstance(step_type, str) or step_type in KNOWN_TYPES:
                continue
            if classes and step_type not in classes:
                result["risk"] += 40
                result["messages"].append(f"Regola CRUSH '{name}' usa la classe '{step_type}' non presente nel cluster")
                result["suggestions"].append(
                    f"Verificare 'ceph osd crush class ls' e le regole che usano '{step_type}'"
                )

    if result["risk"] == 0:
        result["messages"].append("Topologia CRUSH coerente con i dati raccolti")

    result["risk"] = min(result["risk"], 100)
    return result
