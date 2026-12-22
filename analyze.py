#!/usr/bin/env python3
"""Report Ceph 8.9 sullo snapshot corrente.

Uso tipico:
    python3 analyze.py                       # report testuale
    python3 analyze.py --data-dir /path/dir  # snapshot alternativo
    python3 analyze.py --json                # output macchina-leggibile
    python3 analyze.py --no-history          # senza trend MDS
    python3 analyze.py --fail-under 80       # exit 4 se score < 80
    python3 analyze.py --diagnosis-json /tmp/diagnosis.json
"""

import argparse
import json
import os
import sys

from core.correlator import Correlator
from core.facts import build_facts
from core.loader import DataLoader
from core.paths import default_data_dir, default_history_dir
from core.report import ReportBuilder
from core.scoring import ScoreEngine
from modules import (
    balancer,
    bluestore_slow_ops,
    # Fase 1: moduli che consumano file gia' raccolti ma inutilizzati.
    capacity,
    ceph_log_analysis,
    cephfs,
    cephfs_state,
    clock,
    # Fase 2: nuovi comandi P0 del collector.
    cluster_state,
    config,
    crash,
    crush,
    csi_cephfs,
    hardware,
    health,
    mds,
    mds_cache_trend,
    mds_damage,
    mds_lock_deadlock,
    mds_pods,
    mds_replay_lag,
    mds_session_anomaly,
    mgr,
    mon,
    mon_scheduling,
    orchestrator,
    osd,
    perf,
    pg,
    pool,
    pool_settings,
    rados,
    recovery,
    version,
)

FRAMEWORK_VERSION = "8.9"

EXIT_OK = 0
EXIT_MODULE_ERROR = 3
EXIT_SCORE_BELOW_THRESHOLD = 4


def _score(value):
    """Soglia per --fail-under, verificata da argparse."""
    try:
        number = int(value)
    except (TypeError, ValueError):
        raise argparse.ArgumentTypeError(f"score non numerico: {value!r}") from None
    if not 0 <= number <= 100:
        raise argparse.ArgumentTypeError("il score deve essere tra 0 e 100")
    return number


def build_parser():
    data_default = default_data_dir()
    history_default = default_history_dir()
    parser = argparse.ArgumentParser(
        description="Analisi dello snapshot Ceph corrente (framework 8.9)",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "Codici di uscita:\n"
            "  0  report prodotto correttamente\n"
            "  2  argomenti non validi\n"
            "  3  almeno un modulo o una regola di correlazione ha generato un'eccezione\n"
            "  4  score inferiore alla soglia --fail-under\n"
        ),
    )
    parser.add_argument(
        "--data-dir",
        metavar="PATH",
        default=data_default,
        help=f"directory dello snapshot corrente (default: {data_default})",
    )
    parser.add_argument(
        "--history-dir",
        metavar="PATH",
        default=history_default,
        help=f"directory degli snapshot storici (default: {history_default})",
    )
    parser.add_argument(
        "--no-history",
        action="store_true",
        help="non caricare lo storico per il trend della cache MDS",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="stampa un oggetto JSON invece del report testuale",
    )
    parser.add_argument(
        "--fail-under",
        metavar="SCORE",
        type=_score,
        default=None,
        help="esce con codice 4 se lo score finale e' inferiore a SCORE",
    )
    parser.add_argument(
        "--diagnosis-json",
        metavar="PATH",
        default=None,
        help="scrive le correlazioni R1–R20 (diagnosis.json) in PATH; "
        "senza questa opzione non viene scritto alcun file",
    )
    return parser


# ------------------------------------------------------------------------------
# Esecuzione sicura moduli (no crash globale)
# ------------------------------------------------------------------------------
def run_module(name, func, data, *extra_args):
    try:
        return func(data, *extra_args)
    except Exception as e:
        import traceback

        traceback.print_exc()
        return {
            "name": name,
            "risk": 100,
            "error": True,
            "messages": [f"Errore modulo: {str(e)}"],
            "suggestions": ["Verificare integrità dei file JSON", "Controllare compatibilità versione Ceph"],
        }


def build_report(data_dir, history_dir, use_history=True):
    """Carica i dati, esegue i moduli e la correlazione.

    Ritorna ``(payload, moduli, score, diagnosis)``. Il motore di correlazione
    è separato dai moduli: non ne cambia il risk né lo score finale.
    """
    loader = DataLoader(data_dir)
    data = loader.load_all()

    # Storico per il trend della cache MDS (mds_cache_trend.py). Se
    # data/history/ non esiste o non ha snapshot con cache status, il
    # modulo lo dichiara esplicitamente invece di dedurre da un solo punto.
    history_cache_snapshots = []
    history_context = []
    if use_history:
        history_cache_snapshots = loader.load_history_cache_status(history_dir)
        history_context = loader.load_history_context(history_dir)

    # Ordine pensato per troubleshooting reale (cliente-facing)
    modules_results = [
        # --------------------------------------------------
        # OVERVIEW
        # --------------------------------------------------
        run_module("health", health.analyze, data),
        run_module("bluestore_slow_ops", bluestore_slow_ops.analyze, data),
        # --------------------------------------------------
        # CSI / CEPHFS (priorità alta - casi reali Kubernetes)
        # --------------------------------------------------
        run_module("cephfs", cephfs.analyze, data),
        run_module("mds", mds.analyze, data),
        run_module("mds_damage", mds_damage.analyze, data),
        run_module("mds_lock_deadlock", mds_lock_deadlock.analyze, data),
        run_module("mds_replay_lag", mds_replay_lag.analyze, data),
        run_module("mds_cache_trend", mds_cache_trend.analyze, data, history_cache_snapshots),
        run_module("mds_session_anomaly", mds_session_anomaly.analyze, data),
        run_module("mds_pods", mds_pods.analyze, data),
        run_module("csi_cephfs", csi_cephfs.analyze, data),
        run_module("cephfs_state", cephfs_state.analyze, data),
        # --------------------------------------------------
        # CORE STORAGE
        # --------------------------------------------------
        run_module("osd", osd.analyze, data),
        run_module("pg", pg.analyze, data),
        run_module("crush", crush.analyze, data),
        run_module("recovery", recovery.analyze, data),
        run_module("cluster_state", cluster_state.analyze, data),
        # --------------------------------------------------
        # CAPACITY / DISTRIBUZIONE DATI
        # --------------------------------------------------
        run_module("pool", pool.analyze, data),
        run_module("rados", rados.analyze, data),
        run_module("capacity", capacity.analyze, data),
        run_module("pool_settings", pool_settings.analyze, data),
        # --------------------------------------------------
        # PERFORMANCE
        # --------------------------------------------------
        run_module("perf", perf.analyze, data),
        run_module("hardware", hardware.analyze, data),
        # --------------------------------------------------
        # CONTROL PLANE
        # --------------------------------------------------
        run_module("mon", mon.analyze, data),
        run_module("mon_scheduling", mon_scheduling.analyze, data),
        run_module("mgr", mgr.analyze, data),
        run_module("clock", clock.analyze, data),
        run_module("orchestrator", orchestrator.analyze, data),
        # --------------------------------------------------
        # CONFIGURAZIONE
        # --------------------------------------------------
        run_module("version", version.analyze, data),
        run_module("config", config.analyze, data),
        run_module("balancer", balancer.analyze, data),
        # --------------------------------------------------
        # EVENTI / ERRORI
        # --------------------------------------------------
        run_module("crash", crash.analyze, data),
        run_module("ceph_log_analysis", ceph_log_analysis.analyze, data),
    ]

    engine = ScoreEngine(modules_results)
    final_score = engine.compute()
    score_areas = dict(sorted(engine.areas().items(), key=lambda item: -item[1]))

    # Fase 3: il motore di correlazione NON modifica moduli né score.
    # Lavora sui fatti normalizzati e produce diagnosi con evidenze.
    facts = build_facts(data, modules_results, history_context)
    diagnosis = Correlator(facts).diagnose()

    payload = {
        "framework_version": FRAMEWORK_VERSION,
        "data_dir": str(data_dir),
        "history_dir": str(history_dir) if use_history else None,
        "history_snapshots": len(history_cache_snapshots),
        "score": final_score,
        "score_areas": score_areas,
        "modules": modules_results,
        "diagnosis": diagnosis,
    }
    return payload, modules_results, final_score, diagnosis


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)

    data_dir = os.path.expanduser(args.data_dir)
    history_dir = os.path.expanduser(args.history_dir)

    if not os.path.isdir(data_dir):
        parser.error(f"directory dello snapshot non trovata: {data_dir}")

    payload, modules_results, final_score, diagnosis = build_report(
        data_dir, history_dir, use_history=not args.no_history
    )

    if args.diagnosis_json:
        target = os.path.expanduser(args.diagnosis_json)
        parent = os.path.dirname(os.path.abspath(target))
        if not os.path.isdir(parent):
            parser.error(f"directory non trovata per --diagnosis-json: {parent}")
        try:
            with open(target, "w", encoding="utf-8") as handle:
                json.dump(diagnosis, handle, indent=2, default=str)
                handle.write("\n")
        except OSError as error:
            parser.error(f"impossibile scrivere {target}: {error}")

    if args.json:
        print(json.dumps(payload, indent=2, default=str))
    else:
        print("Input directory:", args.data_dir)
        ReportBuilder(modules_results, final_score, diagnosis, payload["score_areas"]).print_console()

    if any(m.get("error") for m in modules_results) or diagnosis.get("errors"):
        return EXIT_MODULE_ERROR
    if args.fail_under is not None and final_score < args.fail_under:
        print(
            f"ERRORE: score {final_score}/100 inferiore alla soglia {args.fail_under}/100",
            file=sys.stderr,
        )
        return EXIT_SCORE_BELOW_THRESHOLD
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
