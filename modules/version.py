"""Versioni dei demoni: release, versioni miste e fine del supporto."""

import datetime
import re

from ._common import as_dict

# major -> (nome, fine supporto prevista, fine supporto dichiarata o None).
# Fonte: ceph/ceph doc/releases/releases.yml, letta il 2026-12-22. Da
# aggiornare a ogni nuova release.
RELEASES = {
    15: ("Octopus", "2022-06-01", "2022-08-09"),
    16: ("Pacific", "2023-10-01", "2024-03-04"),
    17: ("Quincy", "2024-06-01", "2025-01-13"),
    18: ("Reef", "2026-03-20", "2026-03-20"),
    19: ("Squid", "2026-12-02", None),
    20: ("Tentacle", "2027-06-01", None),
    21: ("Umbrella", "2028-06-01", None),
}
VERSION_RE = re.compile(r"ceph version (\d+)\.(\d+)\.(\d+)", re.I)


def _parse(text):
    """(etichetta, major) da 'ceph version 19.2.3 (sha) squid (stable)'."""
    match = VERSION_RE.search(text)
    if not match:
        return text, None
    major = int(match.group(1))
    name = RELEASES.get(major, (None,))[0]
    number = ".".join(match.groups())
    return (f"{name} {number}" if name else number), major


def _snapshot_date(data):
    """Data dello snapshot: rianalizzarne uno vecchio non deve cambiare esito."""
    raw = as_dict(data.get("manifest")).get("timestamp_utc")
    try:
        return datetime.datetime.fromisoformat(str(raw)).date()
    except ValueError:
        return datetime.date.today()


def analyze(data):
    result = {"name": "VERSION", "risk": 0, "messages": [], "suggestions": []}

    overall = as_dict(as_dict(data.get("versions")).get("overall"))
    versions = [v for v in overall if isinstance(v, str) and v]
    if not versions:
        result["messages"].append("Versione non rilevata (dati non disponibili)")
        result["suggestions"].append("Verificare la raccolta di versions.json")
        return result

    parsed = {text: _parse(text) for text in versions}
    labels = sorted({label for label, _ in parsed.values()})
    majors = sorted({major for _, major in parsed.values() if major is not None})

    if len(versions) == 1:
        result["messages"].append(f"Versione Cluster: {labels[0]}")
    else:
        detail = ", ".join(f"{parsed[text][0]} ({overall[text]} demoni)" for text in sorted(versions))
        result["risk"] = 30 if len(majors) > 1 else 15
        result["messages"].append(f"Versioni miste rilevate: {detail}")
        result["suggestions"].append(
            "Completare l'upgrade ('ceph versions', 'ceph orch upgrade status'): "
            "le versioni miste sono previste solo durante l'aggiornamento"
        )

    today = _snapshot_date(data)
    for major in majors:
        if major not in RELEASES:
            result["messages"].append(f"Release {major}: fine supporto non nota a questa versione dell'analyzer")
            continue
        name, target, actual = RELEASES[major]
        if actual and today >= datetime.date.fromisoformat(actual):
            result["risk"] = max(result["risk"], 20)
            result["messages"].append(f"{name}: fuori supporto dal {actual}, nessuna correzione ne' patch di sicurezza")
            result["suggestions"].append(f"Pianificare l'upgrade da {name} a una release supportata")
        elif today >= datetime.date.fromisoformat(target):
            result["messages"].append(f"{name}: fine supporto prevista il {target}, data gia' passata")
            result["suggestions"].append(f"Pianificare l'upgrade da {name}: le correzioni possono cessare a breve")
        elif (datetime.date.fromisoformat(target) - today).days <= 180:
            result["messages"].append(f"{name}: fine supporto prevista il {target}")

    return result
