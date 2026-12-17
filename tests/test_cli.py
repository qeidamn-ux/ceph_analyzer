import json
import os

from conftest import app_copy, data, run_python, write_snapshot

import analyze

PODS = {
    "items": [
        {
            "metadata": {"name": "rook-ceph-mds-mds-a-abcde"},
            "status": {
                "containerStatuses": [
                    {
                        "name": "mds",
                        "state": {"running": {"startedAt": "2026-08-13T09:00:00Z"}},
                    }
                ]
            },
        }
    ]
}


def test_analyze_help_does_not_run_report(tmp_path):
    app = app_copy(tmp_path)

    proc = run_python(app / "analyze.py", app, "--help", tmp_path=tmp_path)

    assert proc.returncode == 0
    assert "--data-dir" in proc.stdout
    assert "--json" in proc.stdout
    assert "FINAL SCORE" not in proc.stdout


def test_analyze_json_output_is_machine_readable(tmp_path):
    app = app_copy(tmp_path)
    custom = tmp_path / "snapshot"
    write_snapshot(custom, data(status={"health": {"status": "HEALTH_OK"}}))

    proc = run_python(
        app / "analyze.py",
        app,
        "--data-dir",
        str(custom),
        "--json",
        "--no-history",
        tmp_path=tmp_path,
    )

    assert proc.returncode == 0, proc.stderr
    payload = json.loads(proc.stdout)
    assert payload["framework_version"] == "8.9"
    assert payload["data_dir"] == str(custom)
    assert payload["history_dir"] is None
    assert payload["history_snapshots"] == 0
    assert isinstance(payload["score"], int)
    assert len(payload["modules"]) == 33
    assert "Input directory" not in proc.stdout


def test_analyze_custom_history_dir_is_used(tmp_path):
    app = app_copy(tmp_path)
    custom = tmp_path / "snapshot"
    history = tmp_path / "history"
    write_snapshot(
        custom,
        data(
            mds_cache_status_by_daemon={"mds-a": {"pool": {"items": 140}}},
            mds_pods_k8s=PODS,
        ),
    )
    for timestamp, items in (("20260813_100000", 100), ("20260813_110000", 120)):
        write_snapshot(
            history / timestamp,
            data(
                mds_cache_status_by_daemon={"mds-a": {"pool": {"items": items}}},
                mds_pods_k8s=PODS,
            ),
        )

    proc = run_python(
        app / "analyze.py",
        app,
        "--data-dir",
        str(custom),
        "--history-dir",
        str(history),
        "--json",
        tmp_path=tmp_path,
    )

    assert proc.returncode == 0, proc.stderr
    payload = json.loads(proc.stdout)
    assert payload["history_dir"] == str(history)
    assert payload["history_snapshots"] == 2
    trend = next(m for m in payload["modules"] if m["name"] == "MDS CACHE TREND")
    assert any("crescita monotona su 3 raccolte" in m for m in trend["messages"])


def test_analyze_fail_under_returns_dedicated_exit_code(tmp_path):
    app = app_copy(tmp_path)

    strict = run_python(app / "analyze.py", app, "--fail-under", "80", tmp_path=tmp_path)
    assert strict.returncode == 4
    assert "inferiore alla soglia" in strict.stderr

    relaxed = run_python(app / "analyze.py", app, "--fail-under", "1", tmp_path=tmp_path)
    assert relaxed.returncode == 0


def test_analyze_missing_data_dir_is_usage_error(tmp_path):
    app = app_copy(tmp_path)

    proc = run_python(
        app / "analyze.py",
        app,
        "--data-dir",
        str(tmp_path / "missing"),
        tmp_path=tmp_path,
    )

    assert proc.returncode == 2
    assert "directory dello snapshot non trovata" in proc.stderr


def test_analyze_module_exception_changes_exit_code(monkeypatch, capsys):
    def boom(values):
        raise RuntimeError("boom")

    monkeypatch.setattr(analyze.health, "analyze", boom)

    # Snapshot esplicito: data/latest_run non esiste in un checkout pulito
    # (e' in .gitignore), quindi il test passava solo sulla macchina di sviluppo.
    sample = os.path.join(os.path.dirname(os.path.abspath(analyze.__file__)), "data", "sample")
    exit_code = analyze.main(["--json", "--data-dir", sample, "--no-history"])

    assert exit_code == 3
    payload = json.loads(capsys.readouterr().out)
    assert payload["modules"][0]["error"] is True


def test_history_help_lists_all_commands(tmp_path):
    app = app_copy(tmp_path)

    proc = run_python(app / "history_analyze.py", app, "--help", tmp_path=tmp_path)

    assert proc.returncode == 0
    for option in ("--history-dir", "--export", "--incident", "--osd-status"):
        assert option in proc.stdout
    assert "Nessuno snapshot" not in proc.stdout


def test_history_custom_dir_and_limit(tmp_path):
    app = app_copy(tmp_path)
    custom = tmp_path / "history"
    write_snapshot(custom / "20260813_100000", data())
    write_snapshot(custom / "20260813_110000", data())

    proc = run_python(
        app / "history_analyze.py",
        app,
        "--history-dir",
        str(custom),
        "1",
        tmp_path=tmp_path,
    )

    assert proc.returncode == 0, proc.stderr
    assert "Snapshot trovati: 2" in proc.stdout
    assert "Analizzando gli ultimi: 1" in proc.stdout


def test_history_invalid_limit_is_usage_error(tmp_path):
    app = app_copy(tmp_path)

    proc = run_python(app / "history_analyze.py", app, "--incident", "0", tmp_path=tmp_path)

    assert proc.returncode == 2
    assert "positivo" in proc.stderr


def test_history_osd_status_keeps_legacy_syntax(tmp_path):
    app = app_copy(tmp_path)
    write_snapshot(
        app / "data" / "history" / "20260813_100000",
        data(
            osd_df={
                "summary": {"total_kb": 1000, "total_kb_used": 500},
                "nodes": [{"id": 0, "type": "osd", "kb": 1000, "kb_used": 500}],
            },
        ),
    )

    proc = run_python(
        app / "history_analyze.py",
        app,
        "--osd-status",
        "20260813_100000",
        "75",
        "85",
        tmp_path=tmp_path,
    )

    assert proc.returncode == 0, proc.stderr
    assert "ANALISI DETTAGLIATA OSD" in proc.stdout
    assert "75" in proc.stdout
