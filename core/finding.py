"""
core/finding.py
---------------
Helper per creare finding strutturati con severità, descrizione
e comandi dinamici già pronti al copia-incolla.

Struttura di un finding:
{
    "severity": "critical" | "warning" | "info" | "ok",
    "title":    "Titolo breve del problema",
    "detail":   "Spiegazione tecnica di cosa sta succedendo e perché è importante",
    "commands": [
        {
            "description": "Cosa fa questo comando",
            "cmd":         "ceph comando --con-valori-reali"
        },
        ...
    ]
}
"""


def finding(severity, title, detail, commands=None):
    """
    Crea un finding strutturato.

    severity : "critical" | "warning" | "info" | "ok"
    title    : stringa breve (max ~60 char) — appare nell'header
    detail   : spiegazione tecnica completa
    commands : lista di dict {"description": str, "cmd": str}
               oppure lista di stringhe (solo cmd, senza description)
    """
    normalized_cmds = []
    for c in commands or []:
        if isinstance(c, str):
            normalized_cmds.append({"description": "", "cmd": c})
        else:
            normalized_cmds.append(c)

    return {
        "severity": severity,
        "title": title,
        "detail": detail,
        "commands": normalized_cmds,
    }


# Shortcut per i 4 livelli
def crit(title, detail, commands=None):
    return finding("critical", title, detail, commands)


def warn(title, detail, commands=None):
    return finding("warning", title, detail, commands)


def info(title, detail, commands=None):
    return finding("info", title, detail, commands)


def ok(title, detail, commands=None):
    return finding("ok", title, detail, commands)


# Mappa severity → peso penalità score
SEVERITY_PENALTY = {
    "critical": 25,
    "warning": 10,
    "info": 0,
    "ok": 0,
}
