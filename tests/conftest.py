"""Fixtures condivise per la suite di test della release 8.9.

Due fonti di dati: gli snapshot in tests/fixtures/snapshots, raccolti con
collect.sh da un cluster Squid 19.2.3 di laboratorio e resi anonimi (vedi il
README accanto), e piccoli dizionari scritti a mano negli stessi formati per
i casi che il laboratorio non produce. Nessun test richiede un cluster.
"""

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

APP_DIR = Path(__file__).resolve().parents[1]
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))


DATA_KEYS = {
    "status": {},
    "health_detail": {},
    "osd_tree": {},
    "osd_dump": {},
    "osd_df": {},
    "pg_stat": {},
    "mon_dump": {},
    "mgr_dump": {},
    "pool_detail": [],
    "versions": {},
    "config_dump": [],
    "balancer": {},
    "crash": [],
    "df": {},
    "pg_dump": {},
    "osd_perf": {},
    "osd_stat": {},
    "osd_df_tree": {},
    "quorum_status": {},
    "mgr_stat": {},
    "osd_perf_sample2": {},
    "manifest": {},
    "pool_settings_by_pool": {},
    "pool_autoscale": {},
    "pool_stats": {},
    "osd_blocked_ops": {},
    "pg_dump_stuck": {},
    "progress": {},
    "time_sync": {},
    "mgr_modules": {},
    "crush_dump": {},
    "crush_tree": {},
    "crush_rule_dump": {},
    "crush_class_ls": {},
    "device_class": {},
    "osd_metadata": [],
    "device_ls": {},
    "orch_ls": {},
    "orch_host_ls": {},
    "orch_ps": {},
    "nfs_cluster_ls": {},
    "fs_ls": [],
    "fs_status": {},
    "fs_dump": {},
    "mds_stat": {},
    "auth": {},
    "ceph_log": [],
    "mds_damage_by_fs": {},
    "subvolumegroup_by_fs": {},
    "mds_perf_dump_by_daemon": {},
    "mds_cache_status_by_daemon": {},
    "mds_session_ls_by_daemon": {},
    "mds_blocked_ops_by_daemon": {},
    "mds_pods_k8s": {},
    "mon_pods_k8s": {},
    "nodes_k8s": {},
    "mds_status_by_daemon": {},
    "mon_status_by_daemon": {},
    "events_failedmount_k8s": {},
    "events_provisioning_k8s": {},
}


def data(**overrides):
    """Dizionario 'data' completo, con override puntuali."""
    result = {key: (value.copy() if isinstance(value, (dict, list)) else value) for key, value in DATA_KEYS.items()}
    result.update(overrides)
    return result


FIXED_FILES = {
    "status": "status.json",
    "health_detail": "health_detail.json",
    "osd_tree": "osd_tree.json",
    "osd_dump": "osd_dump.json",
    "osd_df": "osd_df.json",
    "pg_stat": "pg_stat.json",
    "mon_dump": "mon_dump.json",
    "mgr_dump": "mgr_dump.json",
    "pool_detail": "pool_detail.json",
    "versions": "versions.json",
    "config_dump": "config_dump.json",
    "balancer": "balancer.json",
    "crash": "crash.json",
    "df": "df_detail.json",
    "pg_dump": "pg_dump.json",
    "osd_perf": "osd_perf.json",
    "osd_stat": "osd_stat.json",
    "osd_df_tree": "osd_df_tree.json",
    "quorum_status": "quorum_status.json",
    "mgr_stat": "mgr_stat.json",
    "osd_perf_sample2": "osd_perf_sample2.json",
    "manifest": "manifest.json",
    "pool_autoscale": "pool_autoscale.json",
    "pool_stats": "pool_stats.json",
    "osd_blocked_ops": "osd_blocked_ops.json",
    "pg_dump_stuck": "pg_dump_stuck.json",
    "progress": "progress.json",
    "time_sync": "time_sync.json",
    "mgr_modules": "mgr_modules.json",
    "crush_dump": "crush_dump.json",
    "crush_tree": "crush_tree.json",
    "crush_rule_dump": "crush_rule_dump.json",
    "crush_class_ls": "crush_class_ls.json",
    "device_class": "device_class.json",
    "osd_metadata": "osd_metadata.json",
    "device_ls": "device_ls.json",
    "orch_ls": "orch_ls.json",
    "orch_host_ls": "orch_host_ls.json",
    "orch_ps": "orch_ps.json",
    "nfs_cluster_ls": "nfs_cluster_ls.json",
    "fs_ls": "fs_ls.json",
    "fs_status": "fs_status.json",
    "fs_dump": "fs_dump.json",
    "mds_stat": "mds_stat.json",
    "auth": "auth.json",
    "ceph_log": "ceph_log.json",
    "mds_pods_k8s": "mds_pods_k8s.json",
    "mon_pods_k8s": "mon_pods_k8s.json",
    "nodes_k8s": "nodes_k8s.json",
    "events_failedmount_k8s": "events_failedmount_k8s.json",
    "events_provisioning_k8s": "events_provisioning_k8s.json",
}

GLOB_FILES = {
    "mds_damage_by_fs": "damage_{name}.json",
    "subvolumegroup_by_fs": "subvolgroup_{name}.json",
    "mds_perf_dump_by_daemon": "mds_perf_dump_{name}.json",
    "mds_cache_status_by_daemon": "mds_cache_status_{name}.json",
    "mds_session_ls_by_daemon": "mds_session_ls_{name}.json",
    "mds_blocked_ops_by_daemon": "mds_blocked_ops_{name}.json",
    "mds_status_by_daemon": "mds_status_{name}.json",
    "mon_status_by_daemon": "mon_status_{name}.json",
    "pool_settings_by_pool": "pool_settings_{name}.json",
}


FIXTURES = Path(__file__).resolve().parent / "fixtures" / "snapshots"


def snapshot_data(name):
    """Dati di uno snapshot reale di laboratorio, letti dal vero DataLoader."""
    from core.loader import DataLoader

    return DataLoader(str(FIXTURES / name)).load_all()


def write_snapshot(directory, values):
    """Scrive un snapshot nel formato atteso dal DataLoader."""
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    files = {}
    for key, filename in FIXED_FILES.items():
        if key in values:
            files[filename] = values[key]
    for key, pattern in GLOB_FILES.items():
        for name, content in values.get(key, {}).items():
            files[pattern.format(name=name)] = content
    for filename, content in files.items():
        (directory / filename).write_text(json.dumps(content), encoding="utf-8")
    return directory


def app_copy(tmp_path):
    """Copia del codice in una directory temporanea, senza dati né bytecode."""
    destination = Path(tmp_path) / "ceph_analyzer"
    shutil.copytree(
        APP_DIR,
        destination,
        ignore=shutil.ignore_patterns(
            "__pycache__", "*.pyc", "data", "tests", "collect.conf", "collect.log*", "config_attesi.txt"
        ),
    )
    (destination / "data" / "latest_run").mkdir(parents=True)
    (destination / "data" / "history").mkdir(parents=True)
    return destination


def run_python(script, cwd, *args, tmp_path=None, env_overrides=None):
    """Esegue uno script Python con bytecode fuori dal repo."""
    env = os.environ.copy()
    if env_overrides:
        env.update(env_overrides)
    cache = tmp_path or cwd
    env["PYTHONPYCACHEPREFIX"] = str(Path(cache) / ".pycache_test")
    return subprocess.run(
        [sys.executable, str(script), *[str(a) for a in args]],
        cwd=str(cwd),
        env=env,
        text=True,
        capture_output=True,
        timeout=60,
    )


@pytest.fixture
def sample_data():
    return data
