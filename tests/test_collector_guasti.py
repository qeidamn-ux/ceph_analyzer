"""collect.sh nelle situazioni in cui i dati servono di piu'.

Segreti da rimuovere, MGR assente o bloccato, quorum perso, Rook, durata
massima. I comandi esterni sono finti: qui si prova la logica del collector.
"""

import json
import os
import stat
import subprocess
import tarfile
import time

import pytest
from conftest import app_copy

SECRET = "ValoreFinto123"
CEPH_KEY = "AQ" + "B" * 36 + "=="


def _sandbox(tmp_path, **commands):
    app = app_copy(tmp_path)
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name, body in commands.items():
        path = bin_dir / name
        path.write_text(body, encoding="utf-8")
        path.chmod(path.stat().st_mode | stat.S_IXUSR)
    env = os.environ.copy()
    env.update(PATH=f"{bin_dir}{os.pathsep}/usr/bin:/bin", SCP_DEST="", CMD_TIMEOUT="5")
    return app, env


def _collect(app, env):
    proc = subprocess.run(
        ["/bin/bash", str(app / "collect.sh")], cwd=str(app), env=env, text=True, capture_output=True, timeout=90
    )
    log = (app / "collect.log").read_text(encoding="utf-8")
    snapshots = [p for p in (app / "data" / "history").iterdir() if p.is_dir()]
    snapshot = snapshots[0] if snapshots else None
    manifest = json.loads((snapshot / "manifest.json").read_text(encoding="utf-8")) if snapshot else None
    return proc.returncode, log, snapshot, manifest


def _ceph(tmp_path, answers, default="{}"):
    """Finto 'ceph': {parte degli argomenti: JSON}, lento se il valore e' None."""
    lines = []
    for index, (pattern, answer) in enumerate(answers.items()):
        if answer is None:
            lines.append(f"  *'{pattern}'*) exec sleep 60 ;;")
        else:
            path = tmp_path / f"answer{index}"
            path.write_text(answer if isinstance(answer, str) else json.dumps(answer), encoding="utf-8")
            lines.append(f"  *'{pattern}'*) cat '{path}' ;;")
    return '#!/bin/sh\ncase "$*" in\n' + "\n".join(lines) + f"\n  *) printf '%s' '{default}' ;;\nesac\n"


# ----------------------------------------------------------------- SEGRETI
def test_secrets_are_removed_from_every_file_and_from_the_archive(tmp_path):
    names = [
        "rgw_keystone_admin_password",
        "mgr/dashboard/RGW_API_ACCESS_KEY",
        "mgr/dashboard/RGW_API_SECRET_KEY",
        "mgr/dashboard/GRAFANA_API_PASSWORD",
        "mgr/cephadm/registry_credentials",
    ]
    config_dump = [{"section": "global", "name": name, "value": SECRET} for name in names]
    config_dump.append({"section": "global", "name": "public_network", "value": "192.0.2.0/24"})
    audit = {
        "prefix": "config set",
        "who": "client.rgw",
        "name": "rgw_keystone_admin_password",
        "value": SECRET,
    }
    log = [
        {"channel": "audit", "message": f"from='client.1' cmd=[{json.dumps(audit)}]: dispatch"},
        {"channel": "audit", "message": f"config-key set {json.dumps({'key': 'mgr/x/token', 'val': SECRET})}"},
        {"channel": "cluster", "message": f"imported key {CEPH_KEY}, password={SECRET}"},
        {"channel": "cluster", "message": f"cannot reach https://admin:{SECRET}@registry.example/v2"},
    ]
    auth = {"auth_dump": [{"entity": "client.admin", "key": CEPH_KEY, "caps": {"mds": "allow *"}}]}
    ceph = _ceph(tmp_path, {"config dump": config_dump, "log last": log, "auth ls": auth})
    app, env = _sandbox(tmp_path, ceph=ceph)

    rc, collect_log, snapshot, manifest = _collect(app, env)

    assert rc == 0, collect_log
    for path in snapshot.iterdir():
        text = path.read_text(encoding="utf-8")
        assert SECRET not in text, path.name
        assert CEPH_KEY not in text, path.name
    with tarfile.open(next((app / "data" / "history").glob("*.tar.gz"))) as archive:
        for member in archive.getmembers():
            if member.isfile():
                content = archive.extractfile(member).read()
                assert SECRET.encode() not in content and CEPH_KEY.encode() not in content, member.name

    # Cio' che serve alla diagnosi resta: nomi delle opzioni, entita', cap.
    cleaned = {e["name"]: e["value"] for e in json.loads((snapshot / "config_dump.json").read_text())}
    assert set(names) < set(cleaned)
    assert cleaned["public_network"] == "192.0.2.0/24"
    assert cleaned["mgr/dashboard/RGW_API_SECRET_KEY"] == "<redacted>"
    assert json.loads((snapshot / "auth.json").read_text())["auth_dump"][0]["caps"] == {"mds": "allow *"}
    assert manifest["commands"]["config_dump.json"] == "ok"


# --------------------------------------------------------------------- MGR
def test_commands_answered_by_the_mgr_are_skipped_when_there_is_none(tmp_path):
    ceph = _ceph(tmp_path, {"mgr stat": {"available": False}, "pg dump": None, "osd perf": None})
    app, env = _sandbox(tmp_path, ceph=ceph)

    started = time.monotonic()
    rc, log, snapshot, manifest = _collect(app, env)

    assert rc == 0, log
    assert time.monotonic() - started < 30
    assert manifest["mgr_responding"] is False
    assert manifest["commands"]["pg_dump.json"] == "skipped_no_mgr"
    assert manifest["commands"]["osd_dump.json"] == "ok"
    assert not (snapshot / "osd_perf.json").exists()


def test_hung_mgr_is_detected_after_two_timeouts(tmp_path):
    slow = ("osd df", "pg stat", "balancer", "crash ls", "pool stats", "pg dump", "osd perf", "autoscale-status")
    ceph = _ceph(tmp_path, dict({"mgr stat": {"available": True}}, **dict.fromkeys(slow)))
    app, env = _sandbox(tmp_path, ceph=ceph)
    env["CMD_TIMEOUT"] = "1"

    rc, log, _, manifest = _collect(app, env)

    assert rc == 0, log
    assert "il MGR non risponde" in log
    assert manifest["mgr_responding"] is False
    assert "skipped_no_mgr" in manifest["commands"].values()


def test_max_runtime_publishes_a_partial_snapshot(tmp_path):
    app, env = _sandbox(tmp_path, ceph=_ceph(tmp_path, {"health detail": None}))
    env.update(CMD_TIMEOUT="3", MAX_RUNTIME="1")

    rc, log, snapshot, manifest = _collect(app, env)

    assert rc == 0, log
    assert manifest["commands"]["status.json"] == "ok"
    assert manifest["commands"]["auth.json"] == "skipped_deadline"
    assert (snapshot / "status.json").exists()


# ------------------------------------------------------------- ROOK, QUORUM
def _kubectl(quorum, leader_node="k8s-2"):
    status = json.dumps({"name": "a", "quorum": quorum, "monmap": {"mons": [{"name": n} for n in "abc"]}})
    return f"""#!/bin/sh
case "$*" in
  *'get deploy'*) exit 0 ;;
  *'mon_status'*) printf '%s' '{status}' ;;
  *'spec.nodeName'*) printf '{leader_node}' ;;
  *'daemon_id}}/'*) printf 'a/rook-ceph-mon-a-xyz\\n' ;;
  *' fsid'*) [ -n "$FAKE_FSID" ] || exit 1; echo x ;;
  *'quorum_status'*) printf '{{"quorum_leader_name":"b"}}' ;;
  *) printf '{{}}' ;;
esac
"""


FAILING = "#!/bin/sh\nexit 1\n"


def test_lost_quorum_on_rook_still_produces_a_snapshot(tmp_path):
    app, env = _sandbox(tmp_path, ceph=FAILING, cephadm=FAILING, kubectl=_kubectl([]))

    rc, log, snapshot, manifest = _collect(app, env)

    assert rc == 0, log
    assert manifest["no_quorum"] is True
    assert manifest["mgr_responding"] is None
    assert manifest["commands"]["status.json"] == "skipped_no_quorum"
    assert json.loads((snapshot / "mon_status_a.json").read_text())["quorum"] == []
    assert (snapshot / "mon_pods_k8s.json").exists()
    assert (snapshot / "events_failedmount_k8s.json").exists()


def test_quorum_lost_while_collecting(tmp_path):
    from core.loader import DataLoader
    from modules import mon

    healthy = {"mons": [{"rank": i, "name": n} for i, n in enumerate("abc")], "quorum": [0, 1, 2]}
    slow = dict.fromkeys(("pool ls detail", "versions", "config dump"))
    ceph = _ceph(tmp_path, dict({"mon dump": healthy, "mgr stat": {"available": True}}, **slow))
    app, env = _sandbox(tmp_path, ceph=ceph, kubectl=_kubectl([]))
    env["CMD_TIMEOUT"] = "1"

    rc, log, snapshot, manifest = _collect(app, env)

    assert rc == 0, log
    assert "quorum MON perso durante la raccolta" in log
    assert manifest["no_quorum"] is True
    assert manifest["commands"]["status.json"] == "ok"
    assert manifest["commands"]["auth.json"] == "skipped_no_quorum"
    # mon_dump.json, raccolto prima, dice ancora 3 MON su 3
    assert mon.analyze(DataLoader(str(snapshot)).load_all())["risk"] == 100


def test_existing_quorum_without_admin_access_is_an_access_error(tmp_path):
    app, env = _sandbox(tmp_path, ceph=FAILING, cephadm=FAILING, kubectl=_kubectl([0, 1, 2]))

    rc, log, snapshot, _ = _collect(app, env)

    assert rc == 1
    assert "il problema e' l'accesso client.admin" in log
    assert snapshot is None


@pytest.mark.parametrize("host,collected", [("k8s-2", True), ("k8s-1", False)])
def test_leader_only_mode_uses_the_node_of_the_mon_pod_on_rook(tmp_path, host, collected):
    hostname = f"#!/bin/sh\necho {host}\n"
    app, env = _sandbox(tmp_path, ceph=FAILING, cephadm=FAILING, kubectl=_kubectl([0]), hostname=hostname)
    env.update(SOLO_SE_LEADER="1", FAKE_FSID="1")

    rc, log, snapshot, _ = _collect(app, env)

    assert rc == 0, log
    assert (snapshot is not None) is collected, log
