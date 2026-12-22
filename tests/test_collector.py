import fcntl
import json
import os
import stat
import subprocess
import time
from pathlib import Path

from conftest import app_copy, run_python

APP_DIR = Path(__file__).resolve().parents[1]


def _fake_bin(tmp_path, name, body):
    path = tmp_path / "bin" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR)
    return path


def _sandbox(tmp_path):
    app = app_copy(tmp_path)
    _fake_bin(
        tmp_path,
        "ceph",
        "#!/bin/sh\n"
        'case "$*" in\n'
        '  *\'-s -f json\'*) printf \'{"health":{"status":"HEALTH_OK"}}\' ;;\n'
        "  *'versions -f json'*) printf '{\"overall\":{\"ceph version 19.2.0 squid\":1}}' ;;\n"
        '  *\'auth ls -f json\'*) printf \'{"auth_dump":[{"entity":"client.csi-cephfs","caps":{"mds":"allow"},"key":"TOPSECRET"}]}\' ;;\n'
        '  *\'pool ls detail -f json\'*) printf \'[{"pool_name":"ccdfs","size":3,"min_size":2}]\' ;;\n'
        '  *\'osd pool get\'*) printf \'{"size":3,"min_size":2,"pg_num":32,"pgp_num":32}\' ;;\n'
        '  *\'osd stat -f json\'*) printf \'{"num_osds":3,"num_up_osds":3,"num_in_osds":3,"full":false,"nearfull":false}\' ;;\n'
        '  *\'quorum_status -f json\'*) printf \'{"quorum":[0,1,2],"monmap":{"epoch":5,"mons":[{"name":"mon.a","rank":0}]}}\' ;;\n'
        '  *\'mgr stat -f json\'*) printf \'{"active":"mgr.x","available":true,"num_standby":1}\' ;;\n'
        '  *\'osd df tree -f json\'*) printf \'{"nodes":[{"id":-1,"name":"default","type":"root"},{"id":-2,"name":"srv1","type":"host","kb":1000,"kb_used":400}]}\' ;;\n'
        "  *'-f json'*) printf '{}' ;;\n"
        "esac\n"
        "exit 0\n",
    )
    scp_log = tmp_path / "scp.log"
    _fake_bin(
        tmp_path,
        "scp",
        '#!/bin/sh\nprintf \'%s\\n\' "$*" > "$SCP_LOG"\nexit 0\n',
    )
    env = os.environ.copy()
    env["PATH"] = str(tmp_path / "bin") + os.pathsep + env["PATH"]
    env["SCP_LOG"] = str(scp_log)
    env["SCP_DEST"] = "backup.example:/srv/ceph"
    env["SCP_USER"] = "collector"
    return app, env, scp_log


def _run_collector(app, env):
    return subprocess.run(
        ["/bin/bash", str(app / "collect.sh")],
        cwd=str(app),
        env=env,
        text=True,
        capture_output=True,
        timeout=90,
    )


def test_shell_syntax_and_executable_bits():
    proc = subprocess.run(
        ["/bin/bash", "-n", str(APP_DIR / "collect.sh")],
        text=True,
        capture_output=True,
    )
    assert proc.returncode == 0, proc.stderr
    assert os.access(APP_DIR / "collect.sh", os.X_OK)
    assert os.access(APP_DIR / "analyze.py", os.X_OK)
    assert os.access(APP_DIR / "history_analyze.py", os.X_OK)


def test_collector_creates_symlink_and_transfers_archive(tmp_path):
    app, env, scp_log = _sandbox(tmp_path)

    proc = _run_collector(app, env)

    assert proc.returncode == 0, proc.stdout + proc.stderr
    snapshots = sorted(p for p in (app / "data" / "history").iterdir() if p.is_dir() and p.name[:2] == "20")
    assert len(snapshots) == 1
    assert snapshots[0].name.startswith("20")
    assert not any(p.name.startswith(".tmp_") for p in (app / "data" / "history").iterdir())
    # Ogni comando e' stato eseguito: lo snapshot contiene piu' file.
    assert len(list(snapshots[0].glob("*.json"))) >= 40
    assert (app / "data" / "latest_run").is_symlink()
    assert (app / "data" / "latest_run").resolve() == snapshots[0]

    # Redazione segreti
    auth_text = (snapshots[0] / "auth.json").read_text(encoding="utf-8")
    assert "TOPSECRET" not in auth_text
    assert json.loads(auth_text)["auth_dump"][0]["key"] == "<redacted>"

    # Manifest con esiti comandi e checksum dei file
    manifest = json.loads((snapshots[0] / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["framework_version"] == "8.9"
    assert "squid" in manifest["ceph_version"]
    assert manifest["commands"]["status.json"] == "ok"
    assert len(manifest["files"]["auth.json"]["sha256"]) == 64
    assert manifest["timestamp_utc"].endswith("+00:00")
    assert manifest["health_prev"] is None
    assert manifest["health_now"] == "HEALTH_OK"
    assert manifest["sample_interval_seconds"] == 0

    # Nuovi comandi P0 della Fase 2
    for name in (
        "osd_stat.json",
        "osd_df_tree.json",
        "quorum_status.json",
        "mgr_stat.json",
        "pool_settings_ccdfs.json",
    ):
        assert (snapshots[0] / name).is_file(), name
    pool_settings = json.loads((snapshots[0] / "pool_settings_ccdfs.json").read_text())
    assert pool_settings["pool_name"] == "ccdfs"
    assert pool_settings["pg_num"] == 32

    # Checksum sidecar dell'archivio, verificabile con sha256sum -c
    archives = list((app / "data" / "history").glob("ceph_snapshot_*.tar.gz"))
    assert len(archives) == 1
    sidecars = list((app / "data" / "history").glob("ceph_snapshot_*.tar.gz.sha256"))
    assert len(sidecars) == 1
    verify = subprocess.run(
        ["sha256sum", "-c", sidecars[0].name],
        cwd=str(sidecars[0].parent),
        text=True,
        capture_output=True,
    )
    assert verify.returncode == 0, verify.stdout + verify.stderr

    assert scp_log.exists()
    scp_text = scp_log.read_text(encoding="utf-8")
    assert archives[0].name in scp_text
    assert sidecars[0].name in scp_text

    # L'analyzer continua a leggere le informazioni utili (entity/caps)
    # dopo la redazione della chiave.
    analysis = run_python(
        app / "analyze.py",
        app,
        "--data-dir",
        str(snapshots[0]),
        "--json",
        "--no-history",
        tmp_path=tmp_path,
    )
    assert analysis.returncode == 0, analysis.stderr
    payload = json.loads(analysis.stdout)
    csi = next(m for m in payload["modules"] if m["name"] == "CSI CephFS")
    assert "Configurazione utenti CSI rilevata" in csi["messages"]


def test_collector_skips_k8s_data_when_rook_tools_not_available(tmp_path):
    app, env, _ = _sandbox(tmp_path)
    # kubectl presente ma rook-ceph-tools non raggiungibile: il collector
    # non deve raccogliere pod/nodi di un cluster diverso.
    _fake_bin(tmp_path, "kubectl", "#!/bin/sh\nexit 1\n")

    proc = _run_collector(app, env)

    assert proc.returncode == 0, proc.stdout + proc.stderr
    snapshot = next(p for p in (app / "data" / "history").iterdir() if p.is_dir() and p.name[:2] == "20")
    assert not (snapshot / "mds_pods_k8s.json").exists()
    assert not (snapshot / "mon_pods_k8s.json").exists()
    assert not (snapshot / "nodes_k8s.json").exists()


def test_collector_skips_when_another_collection_holds_lock(tmp_path):
    app, env, _ = _sandbox(tmp_path)
    lock_path = app / ".collect.lock"

    with lock_path.open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        started = time.monotonic()
        proc = _run_collector(app, env)
        elapsed = time.monotonic() - started

    assert proc.returncode == 0
    assert elapsed < 10
    assert not any(p.is_dir() and p.name[:2] == "20" for p in (app / "data" / "history").iterdir())
    assert "gia' in corso" in (app / "collect.log").read_text(encoding="utf-8")


def test_collector_manual_mode_prints_commands_without_collecting(tmp_path):
    app = app_copy(tmp_path)

    proc = subprocess.run(
        ["/bin/bash", str(app / "collect.sh"), "--manual"],
        cwd=str(app),
        env=os.environ.copy(),
        text=True,
        capture_output=True,
        timeout=30,
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "MODALITA MANUALE" in proc.stdout
    assert "ceph" in proc.stdout and "latest_run" in proc.stdout
    snapshots = [p for p in (app / "data" / "history").iterdir() if p.is_dir() and p.name[:2] == "20"]
    assert len(snapshots) == 1
    assert not list(snapshots[0].iterdir())
    assert not (app / "data" / "latest_run").is_symlink()
    assert not list((app / "data" / "history").glob("ceph_snapshot_*.tar.gz"))


def test_collector_timeout_marks_command_as_warn(tmp_path):
    app, env, _ = _sandbox(tmp_path)
    _fake_bin(
        tmp_path,
        "ceph",
        "#!/bin/sh\ncase \"$*\" in\n  *'-s -f json'*) exec sleep 5 ;;\nesac\nprintf '{}'\nexit 0\n",
    )
    env["CMD_TIMEOUT"] = "1"

    started = time.monotonic()
    proc = _run_collector(app, env)
    elapsed = time.monotonic() - started

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert elapsed < 20
    snapshot = next(p for p in (app / "data" / "history").iterdir() if p.is_dir() and p.name[:2] == "20")
    assert not (snapshot / "status.json").exists()
    manifest = json.loads((snapshot / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["commands"]["status.json"] == "warn"


def test_collector_discards_empty_and_invalid_json_outputs(tmp_path):
    app, env, _ = _sandbox(tmp_path)
    _fake_bin(
        tmp_path,
        "ceph",
        "#!/bin/sh\n"
        'case "$*" in\n'
        "  *'-s -f json'*) : ;;\n"
        "  *'versions -f json'*) printf 'not json' ;;\n"
        "  *'-f json'*) printf '{}' ;;\n"
        "esac\n"
        "exit 0\n",
    )

    proc = _run_collector(app, env)

    assert proc.returncode == 0, proc.stdout + proc.stderr
    snapshot = next(p for p in (app / "data" / "history").iterdir() if p.is_dir() and p.name[:2] == "20")
    assert not (snapshot / "status.json").exists()
    assert not (snapshot / "versions.json").exists()
    assert not any(p.name.endswith(".tmp") for p in snapshot.iterdir())
    manifest = json.loads((snapshot / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["commands"]["status.json"] == "empty"
    assert manifest["commands"]["versions.json"] == "invalid_json"


def test_collector_sanitizes_per_filesystem_and_daemon_names(tmp_path):
    app, env, _ = _sandbox(tmp_path)
    _fake_bin(
        tmp_path,
        "ceph",
        "#!/bin/sh\n"
        'case "$*" in\n'
        "  *'fs ls -f json'*) printf '[{\"name\":\"fs/one name\"}]' ;;\n"
        '  *\'fs dump\'*) printf \'{"filesystems":[{"mdsmap":{"fs_name":"fs/one name","info":{"gid_1":{"name":"mds/a b","state":"up:active"}}}}]}\' ;;\n'
        '  *\'-s -f json\'*) printf \'{"health":{"status":"HEALTH_OK"}}\' ;;\n'
        "  *'versions -f json'*) printf '{\"overall\":{\"ceph version 19.2.0 squid\":1}}' ;;\n"
        "  *'-f json'*) printf '{}' ;;\n"
        "esac\n"
        "exit 0\n",
    )

    proc = _run_collector(app, env)

    assert proc.returncode == 0, proc.stdout + proc.stderr
    snapshot = next(p for p in (app / "data" / "history").iterdir() if p.is_dir() and p.name[:2] == "20")
    for name in (
        "damage_fs_one_name.json",
        "subvolgroup_fs_one_name.json",
        "mds_perf_dump_mds_a_b.json",
        "mds_status_mds_a_b.json",
        "mds_cache_status_mds_a_b.json",
        "mds_session_ls_mds_a_b.json",
        "mds_blocked_ops_mds_a_b.json",
    ):
        assert (snapshot / name).is_file(), name
    manifest = json.loads((snapshot / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["commands"]["damage_fs_one_name.json"] == "ok"
    assert manifest["commands"]["mds_perf_dump_mds_a_b.json"] == "ok"


def test_collector_retention_removes_old_archives_too(tmp_path):
    app, env, _ = _sandbox(tmp_path)
    history = app / "data" / "history"
    old_dir = history / "20260101_000000"
    old_dir.mkdir()
    (old_dir / "status.json").write_text("{}", encoding="utf-8")
    old_tar = history / "ceph_snapshot_20260101_000000.tar.gz"
    old_sum = history / "ceph_snapshot_20260101_000000.tar.gz.sha256"
    old_tar.write_text("old", encoding="utf-8")
    old_sum.write_text("old", encoding="utf-8")

    old_time = time.time() - 40 * 86400
    for path in (old_dir, old_tar, old_sum):
        os.utime(path, (old_time, old_time))

    proc = _run_collector(app, env)

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert not old_dir.exists()
    assert not old_tar.exists()
    assert not old_sum.exists()
    assert any(p.is_dir() and p.name[:2] == "20" for p in history.iterdir())


def test_collector_pool_settings_fallback_for_text_output(tmp_path):
    app, env, _ = _sandbox(tmp_path)
    _fake_bin(
        tmp_path,
        "ceph",
        "#!/bin/sh\n"
        'case "$*" in\n'
        "  *'pool ls detail -f json'*) printf '[{\"pool_name\":\"ccdfs\"}]' ;;\n"
        "  *'osd pool get'*) printf 'size: 3\\nmin_size: 2\\nnoscrub: false\\n' ;;\n"
        '  *\'-s -f json\'*) printf \'{"health":{"status":"HEALTH_OK"}}\' ;;\n'
        "  *'-f json'*) printf '{}' ;;\n"
        "esac\n"
        "exit 0\n",
    )

    proc = _run_collector(app, env)

    assert proc.returncode == 0, proc.stdout + proc.stderr
    snapshot = next(p for p in (app / "data" / "history").iterdir() if p.is_dir() and p.name[:2] == "20")
    payload = json.loads((snapshot / "pool_settings_ccdfs.json").read_text())
    assert payload["pool_name"] == "ccdfs"
    assert payload["size"] == "3"
    assert payload["min_size"] == "2"
    assert payload["noscrub"] == "false"


def test_collector_second_perf_sample_when_enabled(tmp_path):
    app, env, _ = _sandbox(tmp_path)
    env["SAMPLE_INTERVAL"] = "1"

    started = time.monotonic()
    proc = _run_collector(app, env)
    elapsed = time.monotonic() - started

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert elapsed < 20
    snapshot = next(p for p in (app / "data" / "history").iterdir() if p.is_dir() and p.name[:2] == "20")
    assert (snapshot / "osd_perf_sample2.json").is_file()
    manifest = json.loads((snapshot / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["sample_interval_seconds"] == 1
    assert manifest["commands"]["osd_perf_sample2.json"] == "ok"


def test_collector_manifest_records_health_transition(tmp_path):
    app, env, _ = _sandbox(tmp_path)
    previous = app / "data" / "history" / "20260102_000000"
    previous.mkdir(parents=True)
    (previous / "status.json").write_text('{"health": {"status": "HEALTH_WARN"}}', encoding="utf-8")
    latest = app / "data" / "latest_run"
    latest.rmdir()
    latest.symlink_to(Path("history") / previous.name)

    proc = _run_collector(app, env)

    assert proc.returncode == 0, proc.stdout + proc.stderr
    snapshots = [p for p in (app / "data" / "history").iterdir() if p.is_dir() and p.name[:2] == "20" and p != previous]
    assert len(snapshots) == 1
    current = snapshots[0]
    manifest = json.loads((current / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["health_prev"] == "HEALTH_WARN"
    assert manifest["health_now"] == "HEALTH_OK"

    analysis = run_python(
        app / "analyze.py",
        app,
        "--data-dir",
        str(current),
        "--json",
        "--no-history",
        tmp_path=tmp_path,
    )
    assert analysis.returncode == 0, analysis.stderr
    payload = json.loads(analysis.stdout)
    health = next(m for m in payload["modules"] if m["name"] == "HEALTH")
    assert any("HEALTH_WARN -> HEALTH_OK (R20)" in m for m in health["messages"])
