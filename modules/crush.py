"""Topologia CRUSH: failure domain, bilanciamento per host, classi e regole.

Consuma i file CRUSH gia' raccolti (crush_*.json, device_class.json,
osd_tree.json) che prima non avevano nessun consumatore.
"""

from ._common import as_dict, as_list, as_number

# Tipi di bucket predefiniti; quelli del cluster vengono da crush_dump.types.
DEFAULT_TYPES = {
    "osd",
    "host",
    "chassis",
    "rack",
    "row",
    "pdu",
    "pod",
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


def _bucket_types(data):
    types = {
        str(entry["name"])
        for entry in as_list(as_dict(data.get("crush_dump")).get("types"))
        if isinstance(entry, dict) and entry.get("name")
    }
    return types | DEFAULT_TYPES


def _rule_name(rule):
    return str(rule.get("rule_name", rule.get("name", "rule")))


def _steps(rule):
    return [step for step in as_list(rule.get("steps")) if isinstance(step, dict)]


def _take(rule):
    """(radice, classe) del primo passo 'take': 'default~nvme' -> ('default', 'nvme')."""
    for step in _steps(rule):
        if step.get("op") == "take":
            root, _, device_class = str(step.get("item_name", "")).partition("~")
            return root, device_class or None
    return None, None


def _domains(tree, root, device_class, domain):
    """Bucket di tipo 'domain' sotto 'root' con almeno un OSD utilizzabile."""
    by_id = {node.get("id"): node for node in tree}
    start = next((node for node in tree if node.get("name") == root), None)
    if start is None:
        return None
    found = set()

    def usable(node):
        if node.get("type") == "osd":
            ok = device_class is None or node.get("device_class") == device_class
            ok = ok and as_number(node.get("crush_weight"), 1) > 0
        else:
            children = [by_id[c] for c in as_list(node.get("children")) if c in by_id]
            ok = any([usable(child) for child in children])
        if ok and node.get("type") == domain:
            found.add(node.get("name"))
        return ok

    usable(start)
    return found


def _check_redundancy(data, result, tree, rules):
    """Confronta size di ogni pool con i domini di guasto realmente disponibili."""
    pools_by_rule = {}
    for pool in as_list(data.get("pool_detail")):
        if isinstance(pool, dict) and as_number(pool.get("size")) > 1:
            pools_by_rule.setdefault(pool.get("crush_rule"), []).append(pool)

    unplaceable, same_host = False, False
    for rule in rules:
        pools = pools_by_rule.get(rule.get("rule_id"))
        choose = [step for step in _steps(rule) if str(step.get("op", "")).startswith("choose")]
        if not pools or len(choose) != 1:
            # Regole a piu' livelli (stretch, EC su rack+host): il conteggio
            # semplice dei domini non vale.
            continue
        domain = str(choose[0].get("type", ""))
        found = _domains(tree, *_take(rule), domain)
        if not found:
            continue
        largest = max(pools, key=lambda pool: as_number(pool.get("size")))
        size = int(as_number(largest.get("size")))
        names = ", ".join(sorted(str(pool.get("pool_name", "?")) for pool in pools)[:5])
        if domain == "osd":
            same_host = True
            result["messages"].append(
                f"Regola '{_rule_name(rule)}' con failure domain 'osd' (pool: {names}): "
                "le copie possono stare tutte sullo stesso host"
            )
        if len(found) < size:
            unplaceable = True
            result["messages"].append(
                f"Regola '{_rule_name(rule)}': {len(found)} domini '{domain}' per pool con size {size} "
                f"({names}): i PG non possono essere completi"
            )
        elif len(found) == size and domain != "osd":
            result["messages"].append(
                f"Regola '{_rule_name(rule)}': {len(found)} domini '{domain}' per size {size}: "
                "se ne cade uno i PG restano degradati finche' non torna"
            )
    if unplaceable:
        result["risk"] += 40
        result["suggestions"].append("Aggiungere domini di guasto o rivedere size/regola CRUSH dei pool elencati")
    if same_host:
        result["risk"] += 30
        result["suggestions"].append("Con piu' host usare una regola con failure domain 'host'")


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
    known_types = _bucket_types(data)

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

    # Failure domain dichiarato dalle regole.
    domains = {
        str(step.get("type"))
        for rule in rules
        for step in _steps(rule)
        if str(step.get("op", "")).startswith("choose") and step.get("type") in known_types
    }
    if domains:
        result["messages"].append("Failure domain rilevato: " + ", ".join(sorted(domains)))
    elif rules:
        result["messages"].append("Failure domain non rilevabile dalle regole CRUSH")

    # La classe sta nel nome del passo 'take' ('default~nvme'), non in 'type'.
    for rule in rules:
        _, device_class = _take(rule)
        if device_class and classes and device_class not in classes:
            result["risk"] += 40
            result["messages"].append(
                f"Regola CRUSH '{_rule_name(rule)}' usa la classe '{device_class}' non presente nel cluster"
            )
            result["suggestions"].append(f"Verificare 'ceph osd crush class ls' e le regole che usano '{device_class}'")

    _check_redundancy(data, result, tree, rules)

    if result["risk"] == 0:
        result["messages"].append("Topologia CRUSH coerente con i dati raccolti")

    result["risk"] = min(result["risk"], 100)
    return result
