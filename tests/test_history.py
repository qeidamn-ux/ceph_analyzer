from conftest import app_copy, data, run_python, write_snapshot

import history_analyze


def _write_history(base, timestamp, **overrides):
    values = data(**overrides)
    snap = write_snapshot(base / timestamp, values)
    (base / f"ceph_snapshot_{timestamp}.tar.gz").write_text("", encoding="utf-8")
    return snap


def test_history_analyzer_generates_report_and_trend(tmp_path):
    app = app_copy(tmp_path)
    history = app / "data" / "history"
    _write_history(history, "20260813_100000", mds_cache_status_by_daemon={"mds-a": {"pool": {"items": 100}}})
    _write_history(history, "20260813_110000", mds_cache_status_by_daemon={"mds-a": {"pool": {"items": 140}}})

    proc = run_python(app / "history_analyze.py", app, tmp_path=tmp_path)

    assert proc.returncode == 0, proc.stderr
    assert "Snapshot trovati: 2" in proc.stdout
    assert "ANALISI TREND" in proc.stdout
    assert "2026-08-13 11:00" in proc.stdout


def test_history_analyzer_handles_empty_history(tmp_path):
    app = app_copy(tmp_path)

    proc = run_python(app / "history_analyze.py", app, tmp_path=tmp_path)

    assert proc.returncode == 1
    assert "Nessuno snapshot" in proc.stdout
    assert not list((app / "data" / "history").glob("*"))


def test_history_analyzer_ignores_archives_and_partial_dirs(tmp_path):
    app = app_copy(tmp_path)
    history = app / "data" / "history"
    _write_history(history, "20260813_100000")
    (history / "20260813_101000").mkdir()
    (history / "ceph_snapshot_20260813_100000.tar.gz").touch()

    proc = run_python(app / "history_analyze.py", app, tmp_path=tmp_path)

    assert proc.returncode == 0, proc.stderr
    assert "Snapshot trovati: 1" in proc.stdout


def test_loader_does_not_include_current_snapshot_when_symlinked_in_app(tmp_path):
    app = app_copy(tmp_path)
    history = app / "data" / "history"
    pods = {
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
    _write_history(
        history, "20260813_090000", mds_cache_status_by_daemon={"mds-a": {"pool": {"items": 100}}}, mds_pods_k8s=pods
    )
    first = _write_history(
        history, "20260813_100000", mds_cache_status_by_daemon={"mds-a": {"pool": {"items": 120}}}, mds_pods_k8s=pods
    )
    second = _write_history(
        history, "20260813_110000", mds_cache_status_by_daemon={"mds-a": {"pool": {"items": 140}}}, mds_pods_k8s=pods
    )
    latest = app / "data" / "latest_run"
    latest.rmdir()
    latest.symlink_to(second, target_is_directory=True)

    proc = run_python(app / "analyze.py", app, tmp_path=tmp_path)

    assert proc.returncode == 0, proc.stderr
    # 2 storici + 1 corrente = 3 punti. Se il symlink fosse incluso nello
    # storico, il conteggio sarebbe 4 (snapshot corrente duplicato).
    assert "cache items in crescita monotona su 3 raccolte" in proc.stdout
    assert "su 4 raccolte" not in proc.stdout
    assert first.exists()


def test_incident_trend_without_extractable_rows_returns_error(capsys):
    assert history_analyze.incident_trend(["not_a_snapshot"]) == 1
    assert "Nessun dato incidente estratto" in capsys.readouterr().out


def test_export_csv_reports_write_error(monkeypatch, tmp_path, capsys):
    history = tmp_path / "history"
    _write_history(history, "20260813_100000")
    monkeypatch.setattr(history_analyze, "HISTORY_DIR", str(history))

    # La directory di destinazione esiste ma non e' un file scrivibile.
    assert history_analyze.export_csv(["20260813_100000"], str(history)) == 1
    assert "impossibile scrivere" in capsys.readouterr().err


def test_export_csv_defaults_to_current_working_directory(monkeypatch, tmp_path, capsys):
    history = tmp_path / "history"
    _write_history(history, "20260813_100000")
    monkeypatch.setattr(history_analyze, "HISTORY_DIR", str(history))
    workdir = tmp_path / "work"
    workdir.mkdir()
    monkeypatch.chdir(workdir)

    assert history_analyze.export_csv(["20260813_100000"]) == 0

    csv_path = workdir / "history_metrics.csv"
    assert csv_path.is_file()
    assert "timestamp" in csv_path.read_text(encoding="utf-8")


def test_history_cli_incident_without_history_data_returns_1(tmp_path):
    app = app_copy(tmp_path)

    proc = run_python(app / "history_analyze.py", app, "--incident", "5", tmp_path=tmp_path)

    assert proc.returncode == 1
    assert "Nessuno snapshot" in proc.stdout


def test_analyze_survives_empty_latest_run(tmp_path):
    app = app_copy(tmp_path)

    proc = run_python(app / "analyze.py", app, tmp_path=tmp_path)

    assert proc.returncode == 0, proc.stderr
    assert "FINAL SCORE" in proc.stdout
    assert "Traceback" not in proc.stderr


def test_analyze_survives_malformed_json(tmp_path):
    app = app_copy(tmp_path)
    latest = app / "data" / "latest_run"
    (latest / "status.json").write_text("{bad", encoding="utf-8")
    (latest / "damage_ccdfs.json").write_text("", encoding="utf-8")

    proc = run_python(app / "analyze.py", app, tmp_path=tmp_path)

    assert proc.returncode == 0, proc.stderr
    assert "FINAL SCORE" in proc.stdout
    assert "Traceback" not in proc.stderr
