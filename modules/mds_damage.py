"""
modules/mds_damage.py
----------------------
Analizza la damage table MDS e lo stato dei subvolume group, per filesystem.

Facts-only: si attiva solo se il collector ha raccolto damage_<fs>.json /
subvolgroup_<fs>.json per almeno un filesystem. In assenza di questi file
(collector non ancora aggiornato, o comando fallito) il modulo non emette
alcun rischio, coerente col principio "insufficient data, non falso negativo".

NOTE (lezione da incidente reale, report cENM 31/07/2026):
- 'ceph tell mds.<fs>:0 damage rm <id>' rimuove SOLO la entry dalla damage
  table, senza correggere il backtrace sottostante: e' pulizia cosmetica,
  non risolutiva. Il tool non deve mai suggerirlo come remediation.
- 'damage repair <id>' NON e' un sottocomando valido di Ceph: non esiste.
  Se un cliente lo propone, va segnalato esplicitamente come comando
  inesistente per evitare tentativi falliti su liste di migliaia di id.
- La remediation corretta e' uno scrub mirato con 'repair,force' ristretto
  ai path/subvolume effettivamente danneggiati (non sulla root, che su
  filesystem con milioni di inode puo' richiedere ore).
"""

from collections import Counter


def analyze(data):
    result = {
        "name": "MDS DAMAGE / SUBVOLUME INTEGRITY",
        "risk": 0,
        "messages": [],
        "suggestions": [],
    }

    damage_by_fs = data.get("mds_damage_by_fs", {})
    subvol_by_fs = data.get("subvolumegroup_by_fs", {})
    damage_by_fs = damage_by_fs if isinstance(damage_by_fs, dict) else {}
    subvol_by_fs = subvol_by_fs if isinstance(subvol_by_fs, dict) else {}

    if not damage_by_fs and not subvol_by_fs:
        result["messages"].append(
            "Dati damage/subvolumegroup non disponibili (facts-only, skip). "
            "Verificare che il collector v8.7+ sia in uso."
        )
        return result

    any_damage = False

    for fs, entries in sorted(damage_by_fs.items(), key=lambda item: str(item[0])):
        if not isinstance(entries, list) or not entries:
            continue

        valid_entries = [e for e in entries if isinstance(e, dict)]
        invalid_entries = len(entries) - len(valid_entries)
        if not valid_entries:
            result["messages"].append(f"[{fs}] {invalid_entries} damage entries in formato non valido: skip.")
            continue

        any_damage = True
        total = len(valid_entries)
        type_counts = Counter(e.get("damage_type", "unknown") for e in valid_entries)

        if invalid_entries:
            result["messages"].append(
                f"[{fs}] {invalid_entries} damage entries in formato non valido ignorate nel conteggio."
            )

        structural = type_counts.get("dentry", 0) + type_counts.get("dir_frag", 0)

        if structural > 0:
            result["risk"] = 100
            result["messages"].append(
                f"CRITICO [{fs}]: {structural} damage strutturali (dentry/dir_frag) "
                f"su {total} totali — possibile perdita di directory o dati, "
                f"non solo metadata di backtrace"
            )
            result["suggestions"].append(
                f"[{fs}] Interrogare in dettaglio prima di qualunque azione: ceph tell mds.{fs}:0 damage ls"
            )
        else:
            # Nessun danno strutturale noto: non concludere che siano tutte
            # backtrace se compaiono tipi 'unknown' o non riconosciuti.
            severity = min(70, 30 + total // 200)
            result["risk"] = max(result["risk"], severity)
            types_str = ", ".join(f"{dtype}: {count}" for dtype, count in type_counts.most_common())
            message = f"[{fs}] {total} damage entries senza tipi strutturali noti (dentry/dir_frag): {types_str}"
            if set(type_counts) == {"backtrace"}:
                message += " — metadata non sincronizzato, struttura directory integra"
            else:
                message += " — tipo non backtrace o sconosciuto: verificare con 'damage ls' prima di concludere"
            result["messages"].append(message)

        for dtype, count in type_counts.most_common():
            result["messages"].append(f"   - {dtype}: {count}")

        result["suggestions"].append(
            f"[{fs}] Repair mirato SOLO sui path/subvolume coinvolti (non sulla "
            f"root, per evitare scrub su interi filesystem con milioni di inode): "
            f"ceph tell mds.{fs}:0 scrub start <path> recursive,repair,force"
        )

    # Subvolume group presente ma "invisibile" al modulo volumes mentre esiste
    # damage sullo stesso fs -> possibile stato inconsistente del modulo mgr
    for fs, groups in sorted(subvol_by_fs.items(), key=lambda item: str(item[0])):
        if isinstance(groups, list) and not groups and damage_by_fs.get(fs):
            result["risk"] = max(result["risk"], 80)
            result["messages"].append(
                f"[{fs}] 'fs subvolumegroup ls' vuoto MA damage presente sullo "
                f"stesso filesystem: possibile stato inconsistente del modulo "
                f"mgr 'volumes' (vista cache MDS vs stato reale)"
            )
            result["suggestions"].append(
                f"[{fs}] Verificare se e' una sessione client stale del modulo volumes: "
                f"ceph mgr module disable volumes && ceph mgr module enable volumes"
            )

    if not any_damage:
        result["messages"].append("Nessuna damage entry rilevata su nessun filesystem")

    # Guardrail espliciti, mostrati solo se e' stata trovata damage reale
    # (non basta che il file damage_<fs>.json esista: puo' legittimamente
    # contenere una lista vuota se il filesystem e' sano)
    if any_damage:
        result["suggestions"].append(
            "NON usare 'damage rm <id>' come fix: rimuove solo la entry dalla "
            "damage table senza correggere il backtrace sottostante (pulizia "
            "cosmetica, non risolutiva)"
        )
        result["suggestions"].append(
            "'damage repair <id>' NON e' un sottocomando Ceph valido: non esiste, "
            "un loop che lo chiama su ogni id fallirebbe sistematicamente"
        )

    result["risk"] = min(result["risk"], 100)
    return result
