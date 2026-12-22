#!/usr/bin/env python3
"""
Analisi storico Ceph - Confronto trend temporali
"""

import argparse
import json
import os
import re
import sys
from datetime import datetime
from pathlib import Path
from typing import Any

from core.paths import default_export_file, default_history_dir
from modules._common import new_crashes

# Default risolto in base al layout (checkout sorgente, CWD o
# CEPH_ANALYZER_DATA_ROOT); --history-dir lo sovrascrive.
HISTORY_DIR = default_history_dir()

# Coerente con modules/mds_lock_deadlock.py: sotto questa soglia una richiesta
# bloccata e' normale contesa transitoria, non un deadlock da segnalare.
BLOCKED_AGE_WARNING_SECONDS = 300

SNAPSHOT_RE = re.compile(r"^20\d{6}_\d{6}$")


def is_rook_managed(snapshot_dir: Path) -> bool:
    """Rileva se lo snapshot proviene da un cluster gestito da rook
    (invece che cephadm), controllando la presenza di dati pod k8s MDS
    raccolti dal collector v8.7+. Usato per filtrare CEPHADM_STRAY_DAEMON,
    falso positivo strutturale su cluster rook (Ceph non riconosce rook
    come orchestratore legittimo, a differenza di cephadm)."""
    k8s = _as_dict(load_json(snapshot_dir / "mds_pods_k8s.json"))
    return bool(k8s.get("items"))


KNOWN_FALSE_POSITIVES_ROOK = {"CEPHADM_STRAY_DAEMON"}


# ------------------------------------------------------------------------------
# UTILITY
# ------------------------------------------------------------------------------
def load_json(filepath: Path) -> dict:
    """Carica JSON in modo sicuro"""
    try:
        with open(filepath) as f:
            return json.load(f)
    except FileNotFoundError:
        # File opzionale non raccolto: silenzioso, come in core/loader.py
        return {}
    except Exception as e:
        print(f"  [WARN] {filepath.name}: JSON non leggibile ({e}), uso default", file=sys.stderr)
        return {}


def _as_dict(value) -> dict:
    """Ritorna value solo se e' un dizionario, altrimenti {}"""
    return value if isinstance(value, dict) else {}


def _as_list(value) -> list:
    """Ritorna value solo se e' una lista, altrimenti []"""
    return value if isinstance(value, list) else []


def _as_number(value, default=0):
    """Evita operazioni aritmetiche su valori non numerici"""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return default
    return value


def get_snapshots() -> list[str]:
    """Ritorna lista timestamp ordinata (dal più recente)"""
    history_path = Path(HISTORY_DIR)
    if not history_path.exists():
        return []

    # Una directory con nome valido ma senza file JSON e' una raccolta
    # interrotta (o una directory creata a mano): non e' uno snapshot
    # confrontabile e non deve entrare nei trend.
    snapshots = [
        d.name
        for d in history_path.iterdir()
        if d.is_dir() and is_valid_snapshot_name(d.name) and any(d.glob("*.json"))
    ]
    return sorted(snapshots, reverse=True)


def parse_timestamp(ts: str) -> datetime:
    """Converte timestamp YYYYMMDD_HHMMSS in datetime"""
    return datetime.strptime(ts, "%Y%m%d_%H%M%S")


def is_valid_snapshot_name(ts: str) -> bool:
    """Accetta solo directory con nome YYYYMMDD_HHMMSS valido"""
    if not SNAPSHOT_RE.match(ts):
        return False
    try:
        parse_timestamp(ts)
    except ValueError:
        return False
    return True


# ------------------------------------------------------------------------------
# METRICHE ESTRATTE
# ------------------------------------------------------------------------------
def extract_metrics(snapshot_dir: Path) -> dict[str, Any]:
    """Estrae metriche chiave da uno snapshot"""

    metrics = {
        "timestamp": snapshot_dir.name,
        "health_status": None,
        "health_status_raw": None,
        "health_filtered_stray": False,
        "num_osds": 0,
        "num_osds_up": 0,
        "num_osds_in": 0,
        "total_capacity_bytes": 0,
        "used_bytes": 0,
        "available_bytes": 0,
        "num_pgs": 0,
        "num_pgs_active_clean": 0,
        "num_pools": 0,
        "num_mons": 0,
        "num_mgrs": 0,
        "cephfs_available": False,
        "num_mds": 0,
        "crash_count": 0,
    }

    # Status / Health
    status = _as_dict(load_json(snapshot_dir / "status.json"))
    if status:
        health = _as_dict(status.get("health"))
        raw_status = health.get("status")
        checks = _as_dict(health.get("checks"))
        metrics["health_status_raw"] = raw_status

        if raw_status and raw_status != "HEALTH_OK" and is_rook_managed(snapshot_dir):
            active_checks = set(checks.keys())
            if active_checks and active_checks.issubset(KNOWN_FALSE_POSITIVES_ROOK):
                # Tutti i check attivi sono falsi positivi noti per rook:
                # il cluster e' di fatto sano
                metrics["health_status"] = "HEALTH_OK"
                metrics["health_filtered_stray"] = True
            else:
                metrics["health_status"] = raw_status
        else:
            metrics["health_status"] = raw_status

    # OSD
    osd_df = _as_dict(load_json(snapshot_dir / "osd_df.json"))
    nodes = _as_list(osd_df.get("nodes"))
    if nodes:
        metrics["num_osds"] = len(nodes)

        # Lo stato IN/OUT e' authoritative in osd_dump.json ('in': 1/0).
        # 'crush_weight' non basta: 'ceph osd out' azzera il reweight, non
        # il peso CRUSH, quindi un OSD out resterebbe contato come in.
        osd_dump = _as_dict(load_json(snapshot_dir / "osd_dump.json"))
        in_by_id = {}
        for osd in _as_list(osd_dump.get("osds")):
            if not isinstance(osd, dict) or "osd" not in osd:
                continue
            in_value = osd.get("in")
            if isinstance(in_value, (int, float, bool)):
                in_by_id[osd["osd"]] = bool(in_value)

        for node in nodes:
            if not isinstance(node, dict):
                continue
            if node.get("status") == "up":
                metrics["num_osds_up"] += 1
            in_flag = in_by_id.get(node.get("id"))
            if in_flag is None:
                # Fallback per snapshot senza osd_dump.json
                in_flag = _as_number(node.get("crush_weight", 0)) > 0
            if in_flag:
                metrics["num_osds_in"] += 1

    # Summary capacity
    s = _as_dict(osd_df.get("summary"))
    if s:
        metrics["total_capacity_bytes"] = _as_number(s.get("total_kb", 0)) * 1024
        metrics["used_bytes"] = _as_number(s.get("total_kb_used", 0)) * 1024
        metrics["available_bytes"] = _as_number(s.get("total_kb_avail", 0)) * 1024

    # PG
    pg_stat = _as_dict(load_json(snapshot_dir / "pg_stat.json"))

    # Struttura reale Squid: i dati sono annidati sotto 'pg_summary',
    # non in cima al JSON come assunto in versioni precedenti dello script
    # (vedi anche modules/pg.py, stessa correzione già applicata li').
    pg_summary = _as_dict(pg_stat.get("pg_summary"))
    metrics["num_pgs"] = _as_number(pg_summary.get("num_pgs", pg_stat.get("num_pgs", 0)))

    states = _as_list(pg_summary.get("num_pg_by_state")) or _as_list(pg_stat.get("pgs_by_state"))
    for pg_state in states:
        if not isinstance(pg_state, dict):
            continue
        # Chiave osservata nella struttura reale Squid: 'name' per il nome
        # dello stato, 'num' per il conteggio. Manteniamo comunque i
        # fallback 'state_name'/'state' e 'count' per compatibilita' con
        # eventuali altre versioni/formati che usano nomi diversi.
        state_name = pg_state.get("name", pg_state.get("state_name", pg_state.get("state", "")))
        count = _as_number(pg_state.get("num", pg_state.get("count", 0)))
        if "active+clean" in str(state_name or ""):
            metrics["num_pgs_active_clean"] += count

    # Pool
    pool_detail = load_json(snapshot_dir / "pool_detail.json")
    if isinstance(pool_detail, list):
        metrics["num_pools"] = len(pool_detail)

    # Mon
    mon_dump = _as_dict(load_json(snapshot_dir / "mon_dump.json"))
    metrics["num_mons"] = len(_as_list(mon_dump.get("mons")))

    # MGR
    mgr_dump = _as_dict(load_json(snapshot_dir / "mgr_dump.json"))
    if mgr_dump and "active_name" in mgr_dump:
        metrics["num_mgrs"] = 1
        metrics["num_mgrs"] += len(_as_list(mgr_dump.get("standbys")))

    # CephFS
    fs_ls = load_json(snapshot_dir / "fs_ls.json")
    if isinstance(fs_ls, list) and len(fs_ls) > 0:
        metrics["cephfs_available"] = True

    mds_stat = _as_dict(load_json(snapshot_dir / "mds_stat.json"))
    fsmap = _as_dict(mds_stat.get("fsmap"))
    if fsmap:
        # Conta i daemon effettivamente presenti, non i rank configurati
        # (max_mds): up contiene gli attivi, info include gli standby-replay
        # assegnati al filesystem, standbys contiene gli standby globali.
        # Stessa logica di modules/mds.py.
        for fs in _as_list(fsmap.get("filesystems")):
            mds_map = _as_dict(_as_dict(fs).get("mdsmap"))
            up = mds_map.get("up", {})
            if isinstance(up, dict):
                metrics["num_mds"] += len(up)
            else:
                metrics["num_mds"] += len(_as_list(up))
            info = _as_dict(mds_map.get("info"))
            for daemon in info.values():
                if _as_dict(daemon).get("state") == "up:standby-replay":
                    metrics["num_mds"] += 1
        metrics["num_mds"] += len(_as_list(fsmap.get("standbys")))

    # Crash
    crash_ls = load_json(snapshot_dir / "crash.json")
    if isinstance(crash_ls, list):
        metrics["crash_count"] = len(new_crashes(crash_ls))

    return metrics


# ------------------------------------------------------------------------------
# INCIDENT TRACKING (deadlock lock MDS, trim journal, scheduling mon)
# ------------------------------------------------------------------------------
def extract_incident_metrics(snapshot_dir: Path) -> dict[str, Any]:
    """Estrae le metriche specifiche per tracciare un incidente MDS in corso
    (deadlock lock, backlog trim, mon fuori quorum per scheduling).

    Progettata per automatizzare la tabella di tracciamento richiesta dalla
    Fase 6.3 di una procedura di recovery reale (agosto 2026): senza un
    delta nel tempo non si distingue un trim "lento" da uno "bloccato".
    Prima di questa funzione, quel tracciamento andava fatto a mano con un
    ciclo 'while true' esterno allo script.
    """
    result = {
        "timestamp": snapshot_dir.name,
        "mds_trim_segments": {},  # {daemon: num_segments}
        "max_blocked_age_seconds": None,
        "max_blocked_daemon": None,
        "mon_pending": [],  # nomi pod mon in stato Pending
    }

    # MDS_TRIM: segmenti non trimmati per daemon, da health_detail.json
    health_detail = _as_dict(load_json(snapshot_dir / "health_detail.json"))
    checks = _as_dict(health_detail.get("checks"))
    mds_trim = _as_dict(checks.get("MDS_TRIM"))
    for entry in _as_list(mds_trim.get("detail")):
        if not isinstance(entry, dict):
            continue
        msg = str(entry.get("message", "") or "")
        # Formato osservato: "mds.ccdfs-b(mds.0): Behind on trimming
        # (633451/1024) max_segments: 1024, num_segments: 633451"
        m = re.search(r"mds\.(\S+?)\(", msg)
        n = re.search(r"num_segments:\s*(\d+)", msg)
        if m and n:
            result["mds_trim_segments"][m.group(1)] = int(n.group(1))

    # Deadlock lock: eta' massima tra le richieste bloccate, da
    # mds_blocked_ops_<daemon>.json (uno o piu' file per snapshot).
    # Sotto la soglia di 300s la contesa e' normale (coerente con
    # modules/mds_lock_deadlock.py) e non va segnalata come deadlock.
    for blocked_file in sorted(snapshot_dir.glob("mds_blocked_ops_*.json")):
        daemon = blocked_file.stem.replace("mds_blocked_ops_", "")
        dump = _as_dict(load_json(blocked_file))
        for op in _as_list(dump.get("ops")):
            if not isinstance(op, dict):
                continue
            age = _as_number(op.get("age", 0))
            if age < BLOCKED_AGE_WARNING_SECONDS:
                continue
            if result["max_blocked_age_seconds"] is None or age > result["max_blocked_age_seconds"]:
                result["max_blocked_age_seconds"] = age
                result["max_blocked_daemon"] = daemon

    # Mon scheduling: pod in stato Pending, da mon_pods_k8s.json
    mon_pods = _as_dict(load_json(snapshot_dir / "mon_pods_k8s.json"))
    for pod in _as_list(mon_pods.get("items")):
        if not isinstance(pod, dict):
            continue
        if _as_dict(pod.get("status")).get("phase") == "Pending":
            result["mon_pending"].append(_as_dict(pod.get("metadata")).get("name", "?"))

    return result


def _format_duration_short(seconds) -> str:
    if seconds is None:
        return "-"
    if seconds >= 86400:
        return f"{seconds / 86400:.1f}g"
    if seconds >= 3600:
        return f"{seconds / 3600:.1f}h"
    if seconds >= 60:
        return f"{seconds / 60:.0f}m"
    return f"{seconds:.0f}s"


def incident_trend(snapshots: list[str], limit: int = 20):
    """Stampa la tabella di tracciamento dell'incidente (trim/deadlock/mon)
    su piu' snapshot, con delta calcolati automaticamente. Automatizza la
    Fase 6.3 di una procedura di recovery MDS (agosto 2026): traccia se il
    trim sta calando costantemente o si e' fermato, senza dover leggere i
    contatori a mano ogni volta.
    """
    print("=" * 100)
    print(" INCIDENT TRACKING - Deadlock lock / Trim journal / Scheduling mon")
    print("=" * 100)
    print()

    if not snapshots:
        print(" Nessuno snapshot trovato in", HISTORY_DIR)
        return 1

    snapshots_to_analyze = list(
        reversed([ts for ts in snapshots[:limit] if is_valid_snapshot_name(ts)])
    )  # dal piu' vecchio al piu' recente

    rows = []
    for ts in snapshots_to_analyze:
        snapshot_dir = Path(HISTORY_DIR) / ts
        if snapshot_dir.exists():
            rows.append(extract_incident_metrics(snapshot_dir))

    if not rows:
        print(" Nessun dato incidente estratto")
        return 1

    # Tutti i daemon MDS visti in almeno uno snapshot, per colonne stabili
    all_daemons = sorted({d for r in rows for d in r["mds_trim_segments"]})
    col_width = 22  # spazio per "valore (delta)" anche con numeri grandi

    header = f"{'ORA':<18}"
    for d in all_daemons:
        header += f"  {d + ' segs':>{col_width}}"
    header += f"  {'delta ultimo':>14}  {'deadlock max age':>18}  {'mon Pending':>14}"
    print(header)
    print("-" * len(header))

    prev_segments = {}
    for r in rows:
        dt = parse_timestamp(r["timestamp"])
        line = f"{dt.strftime('%Y-%m-%d %H:%M'):<18}"

        # Delta calcolato per OGNI daemon e mostrato nella sua colonna;
        # la colonna riepilogativa usa il daemon con il backlog maggiore
        # presente in questa riga, non l'ultimo in ordine alfabetico.
        last_delta_str = "-"
        last_delta_value = None
        for d in all_daemons:
            val = r["mds_trim_segments"].get(d)
            val_str = f"{val:,}" if val is not None else "-"

            if val is not None and d in prev_segments and prev_segments[d] is not None:
                delta = val - prev_segments[d]
                sign = "+" if delta >= 0 else ""
                val_str += f" ({sign}{delta:,})"
                if last_delta_value is None or val >= last_delta_value:
                    last_delta_value = val
                    last_delta_str = f"{sign}{delta:,}"

            line += f"  {val_str:>{col_width}}"
            # Un gap di raccolta non deve azzerare il baseline: si aggiorna
            # solo quando il daemon ha un valore in questo snapshot.
            if val is not None:
                prev_segments[d] = val

        deadlock_str = _format_duration_short(r["max_blocked_age_seconds"])
        if r["max_blocked_daemon"]:
            deadlock_str += f" ({r['max_blocked_daemon']})"

        def _short_mon_name(pod_name: str) -> str:
            # Nome tipico: rook-ceph-mon-a-5fbdf7b746-8mmlp -> vogliamo "a"
            # (la lettera del mon), non l'hash del replicaset.
            # L'hash del ReplicaSet e' base36 ([a-z0-9]), non esadecimale
            m = re.search(r"mon-([a-z0-9]+)-[a-z0-9]+-[a-z0-9]+$", pod_name)
            return m.group(1) if m else pod_name

        mon_str = ",".join(_short_mon_name(n) for n in r["mon_pending"]) or "-"

        line += f"  {last_delta_str:>14}  {deadlock_str:>18}  {mon_str:>14}"
        print(line)

    print("-" * len(header))
    print()

    # Interpretazione automatica sul daemon con il backlog maggiore
    # nell'ultimo snapshot (puo' non essere l'ultimo in ordine alfabetico)
    if len(rows) >= 2 and all_daemons:
        last_segments = rows[-1]["mds_trim_segments"]
        last_daemon = max(last_segments, key=lambda d: last_segments[d]) if last_segments else None
        vals = (
            [
                r["mds_trim_segments"].get(last_daemon)
                for r in rows
                if r["mds_trim_segments"].get(last_daemon) is not None
            ]
            if last_daemon
            else []
        )
        if len(vals) >= 2:
            total_delta = vals[-1] - vals[0]
            if total_delta < 0:
                print(
                    f" Trim su {last_daemon}: IN CALO ({vals[0]:,} -> {vals[-1]:,}) — il drenaggio procede, continuare a monitorare"
                )
            elif total_delta == 0:
                print(
                    f" Trim su {last_daemon}: FERMO ({vals[-1]:,} segmenti, invariato) — se persiste oltre 1-2h, i lock potrebbero non essersi davvero sbloccati (vedi Fase 5.1 della procedura)"
                )
            else:
                print(
                    f" Trim su {last_daemon}: IN CRESCITA ({vals[0]:,} -> {vals[-1]:,}, +{total_delta:,}) — il backlog sta aumentando, non diminuendo"
                )
        print()

    # max_blocked_age_seconds e' impostato solo oltre BLOCKED_AGE_WARNING_SECONDS
    if rows[-1]["max_blocked_age_seconds"] is not None:
        print(
            f" Deadlock ancora presente: {_format_duration_short(rows[-1]['max_blocked_age_seconds'])} "
            f"su {rows[-1]['max_blocked_daemon']} — vedi modulo MDS LOCK DEADLOCK per il dettaglio"
        )
    else:
        print(" Nessuna richiesta bloccata anomala nell'ultimo snapshot")

    if rows[-1]["mon_pending"]:
        print(f" Mon ancora Pending: {', '.join(rows[-1]['mon_pending'])} — Gate 1 non superato")
    else:
        print(" Nessun mon in stato Pending nell'ultimo snapshot")

    print("=" * 100)
    return 0


def analyze_critical_osds(snapshot_dir: Path, warn_threshold: float = 80.0, critical_threshold: float = 90.0):
    """
    Analizza OSD che si avvicinano alle soglie di utilizzo

    Args:
        snapshot_dir: Directory dello snapshot
        warn_threshold: Soglia warning (default 80%)
        critical_threshold: Soglia critica (default 90%)

    Returns:
        Dict con OSD problematici categorizzati
    """
    osd_df = load_json(snapshot_dir / "osd_df.json")

    result = {
        "critical": [],  # >= critical_threshold
        "warning": [],  # >= warn_threshold e < critical_threshold
        "healthy": [],  # < warn_threshold
    }

    if not osd_df or "nodes" not in osd_df:
        return result

    for node in osd_df["nodes"]:
        osd_id = node.get("id", -1)
        osd_name = node.get("name", f"osd.{osd_id}")

        # Calcola utilizzo percentuale
        total_kb = node.get("kb", 0)
        used_kb = node.get("kb_used", 0)

        if total_kb == 0:
            continue

        usage_pct = (used_kb / total_kb) * 100

        osd_info = {
            "id": osd_id,
            "name": osd_name,
            "usage_pct": usage_pct,
            "total_gb": total_kb / (1024 * 1024),
            "used_gb": used_kb / (1024 * 1024),
            "avail_gb": node.get("kb_avail", 0) / (1024 * 1024),
            "status": node.get("status", "unknown"),
            "crush_weight": node.get("crush_weight", 0),
        }

        if usage_pct >= critical_threshold:
            result["critical"].append(osd_info)
        elif usage_pct >= warn_threshold:
            result["warning"].append(osd_info)
        else:
            result["healthy"].append(osd_info)

    # Ordina per utilizzo decrescente
    result["critical"].sort(key=lambda x: x["usage_pct"], reverse=True)
    result["warning"].sort(key=lambda x: x["usage_pct"], reverse=True)

    return result


def print_critical_osds_report(critical_osds: dict):
    """Stampa report degli OSD critici"""

    if not critical_osds["critical"] and not critical_osds["warning"]:
        print("  ✓ Nessun OSD in stato critico o warning")
        return

    print()
    print(" " + "─" * 88)
    print("  DETTAGLIO OSD CRITICI")
    print(" " + "─" * 88)

    if critical_osds["critical"]:
        print()
        print(f"  🔴 CRITICI (≥90%): {len(critical_osds['critical'])} OSD")
        print()
        print(f"  {'OSD':<12}  {'Usage':>6}  {'Used':>10}  {'Avail':>10}  {'Total':>10}  {'Status':<6}")
        print("  " + "─" * 76)

        for osd in critical_osds["critical"]:
            print(
                f"  {osd['name']:<12}  {osd['usage_pct']:>5.1f}%  "
                f"{osd['used_gb']:>9.1f}G  {osd['avail_gb']:>9.1f}G  "
                f"{osd['total_gb']:>9.1f}G  {osd['status']:<6}"
            )

    if critical_osds["warning"]:
        print()
        print(f"  ⚠️  WARNING (80-89%): {len(critical_osds['warning'])} OSD")
        print()
        print(f"  {'OSD':<12}  {'Usage':>6}  {'Used':>10}  {'Avail':>10}  {'Total':>10}  {'Status':<6}")
        print("  " + "─" * 76)

        for osd in critical_osds["warning"]:
            print(
                f"  {osd['name']:<12}  {osd['usage_pct']:>5.1f}%  "
                f"{osd['used_gb']:>9.1f}G  {osd['avail_gb']:>9.1f}G  "
                f"{osd['total_gb']:>9.1f}G  {osd['status']:<6}"
            )

    print(" " + "─" * 88)

    # Raccomandazioni

    if critical_osds["critical"]:
        print()
        print("  💡 RACCOMANDAZIONI:")
        print("     - Verificare bilanciamento CRUSH map")
        print("     - Considerare l'aggiunta di nuovi OSD")
        print("     - Identificare e rimuovere dati obsoleti")
        print("     - Verificare eventuali PG sbilanciati su questi OSD")


# ------------------------------------------------------------------------------
# REPORT COMPARAZIONE
# ------------------------------------------------------------------------------
def compare_snapshots(snapshots: list[str], limit: int = 10):
    """Compara gli ultimi N snapshot"""

    print("=" * 90)
    print(" ANALISI STORICO CEPH - TREND TEMPORALI")
    print("=" * 90)
    print()

    if not snapshots:
        print(" Nessuno snapshot trovato in", HISTORY_DIR)
        return 1

    # Limita numero snapshot
    snapshots_to_analyze = [ts for ts in snapshots[:limit] if is_valid_snapshot_name(ts)]

    print(f" Snapshot trovati: {len(snapshots)}")
    print(f" Analizzando gli ultimi: {len(snapshots_to_analyze)}")
    print()

    # Estrai metriche per ogni snapshot
    metrics_list = []
    for ts in snapshots_to_analyze:
        snapshot_dir = Path(HISTORY_DIR) / ts
        if snapshot_dir.exists():
            m = extract_metrics(snapshot_dir)
            metrics_list.append(m)

    if not metrics_list:
        print(" Nessuna metrica estratta")
        return 1

    # -------------------------
    # TABELLA COMPARATIVA
    # -------------------------
    print("─" * 90)
    print(f"{'SNAPSHOT':<18}  {'HEALTH':<13}  {'OSDs':>7}  {'PGs':>12}  {'Used%':>6}  {'Crash':>5}  {'MDS':>3}")
    print(f"{'':18}  {'':13}  {'(up/tot)':>7}  {'(clean/tot)':>12}  {'':>6}  {'':>5}  {'':>3}")
    print("─" * 90)

    for m in metrics_list:
        ts = m["timestamp"]
        dt = parse_timestamp(ts)
        date_str = dt.strftime("%Y-%m-%d %H:%M")

        health = m["health_status"] or "N/A"
        health_icon = {
            "HEALTH_OK": "✓",
            "HEALTH_WARN": "⚠",
            "HEALTH_ERR": "✗",
        }.get(health, "?")

        health_display = f"{health_icon} {health}"
        osds = f"{m['num_osds_up']}/{m['num_osds']}"
        pgs = f"{m['num_pgs_active_clean']}/{m['num_pgs']}"

        # Calcola uso percentuale
        used_pct = 0
        if m["total_capacity_bytes"] > 0:
            used_pct = (m["used_bytes"] / m["total_capacity_bytes"]) * 100

        crash_str = str(m["crash_count"]) if m["crash_count"] > 0 else "-"
        mds_str = str(m["num_mds"]) if m["cephfs_available"] else "-"

        star = "*" if m.get("health_filtered_stray") else " "
        print(
            f"{date_str:<18}  {health_display:<13}{star} {osds:>7}  "
            f"{pgs:>12}  {used_pct:>5.1f}%  {crash_str:>5}  {mds_str:>3}"
        )

    print("─" * 90)
    if any(m.get("health_filtered_stray") for m in metrics_list):
        print(
            " * HEALTH_OK mostrato al netto di CEPHADM_STRAY_DAEMON — atteso su "
            "cluster rook (Ceph non riconosce rook come orchestratore); "
            "stato grezzo disponibile in health_status_raw"
        )
    print()

    # -------------------------
    # TREND ANALYSIS
    # -------------------------
    print(" ANALISI TREND")
    print()

    if len(metrics_list) >= 2:
        latest = metrics_list[0]
        oldest = metrics_list[-1]

        # Variazione capacity
        cap_delta = latest["used_bytes"] - oldest["used_bytes"]
        cap_delta_gb = cap_delta / (1024**3)

        print(f"  • Variazione capacità usata: {cap_delta_gb:+.2f} GB")

        # Variazione crash
        crash_delta = latest["crash_count"] - oldest["crash_count"]
        if crash_delta > 0:
            print(f"  • Nuovi crash rilevati: {crash_delta}")
        elif crash_delta < 0:
            print(f"  • Crash risolti: {abs(crash_delta)}")

        # Variazione OSD
        osd_delta = latest["num_osds"] - oldest["num_osds"]
        if osd_delta != 0:
            print(f"  • Variazione OSD: {osd_delta:+d}")

        # Health trend
        health_states = [m["health_status"] for m in metrics_list if m["health_status"]]
        if health_states:
            if all(h == "HEALTH_OK" for h in health_states):
                print("  • Stato health: ✓ Stabile OK")
            elif any(h == "HEALTH_ERR" for h in health_states):
                print("  • Stato health: ✗ Errori rilevati nel periodo")
            else:
                print("  • Stato health: ⚠ Warning nel periodo")

    print()

    # -------------------------
    # ANALISI OSD CRITICI (snapshot più recente)
    # -------------------------
    if metrics_list:
        latest_snapshot = Path(HISTORY_DIR) / metrics_list[0]["timestamp"]
        critical_osds = analyze_critical_osds(latest_snapshot)
        print_critical_osds_report(critical_osds)

    print()
    print("=" * 90)
    return 0


# ------------------------------------------------------------------------------
# EXPORT CSV
# ------------------------------------------------------------------------------
def export_csv(snapshots: list[str], output_file: str = None):
    """Esporta metriche in CSV per analisi esterna"""

    import csv

    if output_file is None:
        output_file = default_export_file()

    metrics_list = []
    for ts in snapshots:
        if not is_valid_snapshot_name(ts):
            continue
        snapshot_dir = Path(HISTORY_DIR) / ts
        if snapshot_dir.exists():
            metrics_list.append(extract_metrics(snapshot_dir))

    if not metrics_list:
        print(" Nessuna metrica da esportare")
        return 1

    # Scrivi CSV
    try:
        with open(output_file, "w", newline="", encoding="utf-8") as f:
            # Usa le chiavi del primo elemento come header
            fieldnames = metrics_list[0].keys()
            writer = csv.DictWriter(f, fieldnames=fieldnames)

            writer.writeheader()
            for m in metrics_list:
                writer.writerow(m)
    except OSError as error:
        print(f"ERRORE: impossibile scrivere {output_file}: {error}", file=sys.stderr)
        return 1

    print(f"✓ Metriche esportate in: {output_file}")
    return 0


# ------------------------------------------------------------------------------
# COMANDO: OSD STATUS
# ------------------------------------------------------------------------------
def osd_status_report(snapshot_ts: str = None, warn: float = 80.0, crit: float = 90.0):
    """Report dettagliato stato OSD per uno snapshot specifico"""

    snapshots = get_snapshots()

    if not snapshots:
        print("❌ Nessuno snapshot disponibile")
        return 1

    # Usa snapshot più recente se non specificato
    if not snapshot_ts:
        snapshot_ts = snapshots[0]
    elif snapshot_ts not in snapshots:
        print(f"❌ Snapshot '{snapshot_ts}' non trovato")
        print(f"   Disponibili: {', '.join(snapshots[:5])}")
        return 1

    snapshot_dir = Path(HISTORY_DIR) / snapshot_ts
    dt = parse_timestamp(snapshot_ts)

    print("=" * 90)
    print(f" ANALISI DETTAGLIATA OSD - {dt.strftime('%Y-%m-%d %H:%M:%S')}")
    print("=" * 90)
    print()

    # Estrai metriche generali
    metrics = extract_metrics(snapshot_dir)

    total_capacity = metrics["total_capacity_bytes"]
    used_pct = (metrics["used_bytes"] / total_capacity * 100) if total_capacity > 0 else 0

    print(f" Health Status: {metrics['health_status']}")
    print(f" OSD Totali:    {metrics['num_osds']} (UP: {metrics['num_osds_up']}, IN: {metrics['num_osds_in']})")
    print(f" Capacità Tot:  {metrics['total_capacity_bytes'] / (1024**4):.2f} TiB")
    print(f" Utilizzo:      {metrics['used_bytes'] / (1024**4):.2f} TiB ({used_pct:.1f}%)")
    print()

    # Analisi OSD critici
    critical_osds = analyze_critical_osds(snapshot_dir, warn, crit)

    print(" 📊 DISTRIBUZIONE UTILIZZO OSD:")
    print(f"    🟢 Healthy (<{warn}%):   {len(critical_osds['healthy'])} OSD")
    print(f"    🟡 Warning ({warn}-{crit}%):  {len(critical_osds['warning'])} OSD")
    print(f"    🔴 Critical (≥{crit}%):  {len(critical_osds['critical'])} OSD")

    print_critical_osds_report(critical_osds)

    # Statistiche aggiuntive
    if critical_osds["healthy"]:
        avg_healthy = sum(o["usage_pct"] for o in critical_osds["healthy"]) / len(critical_osds["healthy"])
        print()
        print(" 📈 STATISTICHE:")
        print(f"    Utilizzo medio OSD healthy: {avg_healthy:.1f}%")

        if critical_osds["critical"]:
            avg_critical = sum(o["usage_pct"] for o in critical_osds["critical"]) / len(critical_osds["critical"])
            print(f"    Utilizzo medio OSD critical: {avg_critical:.1f}%")
            print(f"    Delta: {avg_critical - avg_healthy:.1f}% (sbilanciamento)")

    print()
    print("=" * 90)
    return 0


# ------------------------------------------------------------------------------
# MAIN
# ------------------------------------------------------------------------------
def _parse_number(parser, value, cast, label):
    """Evita traceback su argomenti CLI non numerici."""
    try:
        return cast(value)
    except (TypeError, ValueError):
        parser.error(f"{label} deve essere un numero, ricevuto: {value!r}")


def build_parser():
    history_default = default_history_dir()
    parser = argparse.ArgumentParser(
        description="Analisi storico Ceph - trend temporali e incident tracking",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "Esempi:\n"
            "  ./history_analyze.py 5\n"
            "  ./history_analyze.py --incident 30\n"
            "  ./history_analyze.py --osd-status 20260423_114900 75 85\n"
            "  ./history_analyze.py --history-dir /path/to/history --export\n"
            "\n"
            "Codici di uscita:\n"
            "  0  comando completato\n"
            "  1  nessuno snapshot/dato disponibile o errore di esportazione\n"
            "  2  argomenti non validi\n"
        ),
    )
    parser.add_argument(
        "count",
        nargs="?",
        type=int,
        metavar="N",
        default=None,
        help="mostra gli ultimi N snapshot (default: 10)",
    )
    parser.add_argument(
        "--history-dir",
        metavar="PATH",
        default=None,
        help=f"directory degli snapshot storici (default: {history_default})",
    )
    commands = parser.add_mutually_exclusive_group()
    commands.add_argument(
        "--export",
        action="store_true",
        help="esporta le metriche in CSV (history_metrics.csv)",
    )
    commands.add_argument(
        "--incident",
        nargs="?",
        const=20,
        type=int,
        metavar="N",
        help="traccia trim/deadlock MON su gli ultimi N snapshot (default: 20)",
    )
    commands.add_argument(
        "--osd-status",
        nargs="*",
        metavar="ARG",
        help="report OSD: [timestamp] [warn%%] [crit%%]",
    )
    return parser


def main(argv=None):
    global HISTORY_DIR

    parser = build_parser()
    args = parser.parse_args(argv)

    if args.count is not None and args.count < 1:
        parser.error("il numero di snapshot deve essere positivo")
    if args.incident is not None and args.incident < 1:
        parser.error("il numero di snapshot per --incident deve essere positivo")

    if args.history_dir is not None:
        HISTORY_DIR = str(Path(os.path.expanduser(args.history_dir)))
    if not Path(HISTORY_DIR).is_dir():
        parser.error(f"directory storico non trovata: {HISTORY_DIR}")

    snapshots = get_snapshots()

    if args.export:
        return export_csv(snapshots)

    if args.incident is not None:
        return incident_trend(snapshots, limit=args.incident)

    if args.osd_status is not None:
        parts = args.osd_status
        if len(parts) > 3:
            parser.error("--osd-status accetta al massimo: timestamp warn crit")
        snapshot_ts = parts[0] if parts else None
        warn = _parse_number(parser, parts[1], float, "soglia warn") if len(parts) > 1 else 80.0
        crit = _parse_number(parser, parts[2], float, "soglia critical") if len(parts) > 2 else 90.0
        return osd_status_report(snapshot_ts, warn, crit)

    return compare_snapshots(snapshots, limit=args.count if args.count else 10)


if __name__ == "__main__":
    sys.exit(main())
