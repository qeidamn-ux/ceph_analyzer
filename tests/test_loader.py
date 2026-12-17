import json

from conftest import write_snapshot

from core.loader import DataLoader


def test_missing_empty_and_malformed_json_use_defaults(tmp_path, capsys):
    (tmp_path / "empty.json").write_text("", encoding="utf-8")
    (tmp_path / "broken.json").write_text("{not json", encoding="utf-8")

    loader = DataLoader(str(tmp_path))

    assert loader._load("missing.json", default=[]) == []
    assert loader._load("empty.json", default={"x": 1}) == {"x": 1}
    assert loader._load("broken.json") == {}

    warnings = capsys.readouterr().err
    assert "empty.json" in warnings
    assert "broken.json" in warnings


def test_load_glob_extracts_name_and_skips_bad_files(tmp_path, capsys):
    (tmp_path / "damage_ccdfs.json").write_text(json.dumps([{"a": 1}]), encoding="utf-8")
    (tmp_path / "damage_other.json").write_text("{bad", encoding="utf-8")
    (tmp_path / "damage_empty.json").write_text("", encoding="utf-8")

    result = DataLoader(str(tmp_path))._load_glob("damage_*.json")

    assert result == {"ccdfs": [{"a": 1}]}
    assert "damage_other.json" in capsys.readouterr().err


def test_load_all_reads_df_detail_json(tmp_path):
    # La chiave logica 'df' viene scritta nel file df_detail.json.
    write_snapshot(tmp_path, {"df": {"pools": [{"name": "ccdfs"}]}})
    result = DataLoader(str(tmp_path)).load_all()
    assert result["df"] == {"pools": [{"name": "ccdfs"}]}


def test_history_excludes_current_snapshot_symlink(tmp_path):
    history = tmp_path / "data" / "history"
    old = write_snapshot(
        history / "20260813_100000",
        {"mds_cache_status_by_daemon": {"ccdfs-a": {"pool": {"items": 10}}}},
    )
    current = write_snapshot(
        history / "20260813_110000",
        {"mds_cache_status_by_daemon": {"ccdfs-a": {"pool": {"items": 20}}}},
    )
    (history / "not_a_snapshot").mkdir()
    (tmp_path / "data" / "latest_run").symlink_to(current, target_is_directory=True)

    snapshots = DataLoader(str(tmp_path / "data" / "latest_run")).load_history_cache_status(str(history))

    assert len(snapshots) == 1
    assert snapshots[0]["cache_status"]["ccdfs-a"]["pool"]["items"] == 10
    assert old.exists()


def test_history_without_symlink_keeps_all_timestamp_dirs(tmp_path):
    history = tmp_path / "data" / "history"
    write_snapshot(history / "20260813_100000", {"mds_cache_status_by_daemon": {"ccdfs-a": {"pool": {"items": 10}}}})
    write_snapshot(history / "20260813_110000", {"mds_cache_status_by_daemon": {"ccdfs-a": {"pool": {"items": 20}}}})
    (tmp_path / "data" / "latest_run").mkdir(parents=True)

    snapshots = DataLoader(str(tmp_path / "data" / "latest_run")).load_history_cache_status(str(history))

    assert len(snapshots) == 2
