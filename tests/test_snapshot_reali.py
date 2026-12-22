"""Analisi degli snapshot reali di laboratorio (tests/fixtures/snapshots).

I test con dizionari scritti a mano passavano anche quando i nomi dei campi
non esistevano in Ceph. Qui l'ingresso e' l'output vero di Squid 19.2.3.
"""

import json
import re

import pytest
from conftest import FIXTURES, app_copy, run_python, snapshot_data

from core.facts import build_facts
from modules import cephfs_state, config, crush, mon, pool_settings, version

# nome: (punteggio minimo, massimo, regole che devono scattare, aree a rischio)
EXPECTED = {
    "healthy": (100, 100, [], []),
    "config_flags": (70, 85, ["R17"], ["configurazione", "spazio"]),
    "nfs_crash": (50, 70, ["R17", "R19"], ["configurazione", "eventi", "spazio"]),
    "osd_down": (45, 70, [], ["dati", "eventi"]),
    "backfill_toofull": (20, 40, ["R4"], ["dati", "spazio"]),
    "mon_down": (50, 70, [], ["mon"]),
    "mds_cache": (60, 75, [], ["cephfs", "configurazione"]),
    "mgr_hung": (30, 50, ["R10"], ["gestione"]),
    "mgr_down": (0, 30, ["R10"], ["dati", "gestione", "prestazioni", "spazio"]),
}


def _analyze(tmp_path, name):
    app = app_copy(tmp_path)
    proc = run_python(
        app / "analyze.py", app, "--data-dir", FIXTURES / name, "--json", "--no-history", tmp_path=tmp_path
    )
    assert proc.returncode == 0, proc.stderr
    return json.loads(proc.stdout)


def _module(payload, name):
    return next(m for m in payload["modules"] if m["name"] == name)


@pytest.mark.parametrize("name", EXPECTED)
def test_score_and_rules_on_real_snapshot(tmp_path, name):
    low, high, rules, areas = EXPECTED[name]
    payload = _analyze(tmp_path, name)

    assert low <= payload["score"] <= high, payload["score_areas"]
    assert payload["diagnosis"]["matched"] == rules
    assert payload["diagnosis"]["errors"] == []
    assert sorted(payload["score_areas"]) == areas


def test_lost_quorum_is_reported_from_the_local_mon(tmp_path):
    payload = _analyze(tmp_path, "no_quorum")

    assert payload["score"] == 0
    assert payload["score_areas"]["mon"] == 100
    assert _module(payload, "MON")["risk"] == 100


def test_every_fixture_is_covered():
    assert {path.name for path in FIXTURES.iterdir() if path.is_dir()} == set(EXPECTED) | {"no_quorum"}


def test_fixtures_hold_no_secrets_or_real_addresses():
    for path in FIXTURES.glob("*/*.json"):
        text = path.read_text(encoding="utf-8")
        assert not re.search(r"AQ[A-Za-z0-9+/]{36}==", text), path
        # 192.0.2.0/24 e' riservata alla documentazione (RFC 5737).
        addresses = set(re.findall(r"(?<![\d.])\d{1,3}(?:\.\d{1,3}){3}(?=[:\"/ ])", text))
        assert all(a.startswith("192.0.2.") or a == "0.0.0.0" for a in addresses), (path, addresses)


def test_facts_read_the_real_field_names():
    facts = build_facts(snapshot_data("nfs_crash"))
    assert "nfs" in facts["mgr"]["disabled_modules"]
    assert facts["orchestrator"]["nfs_clusters"] == ["pool .nfs"]
    assert facts["events"]["crashes"] >= 1

    facts = build_facts(snapshot_data("config_flags"))
    assert facts["pool"]["autoscale_off"]
    assert facts["pool"]["target_exceeded"]
    assert facts["pool"]["scrub_disabled"]

    facts = build_facts(snapshot_data("backfill_toofull"))
    assert facts["pg"]["toofull"] > 0
    assert facts["pg"]["stuck"]


# --------------------------------------------- lo stesso dato reale, alterato
def test_pool_with_deep_scrub_off_is_reported():
    assert pool_settings.analyze(snapshot_data("healthy"))["risk"] == 0
    result = pool_settings.analyze(snapshot_data("config_flags"))
    assert result["risk"] > 0
    assert "nodeep-scrub" in " ".join(result["messages"])


def test_cephfs_without_standby_is_reported():
    values = snapshot_data("healthy")
    assert cephfs_state.analyze(values)["risk"] == 0
    fsmap = values["fs_dump"]
    fsmap["standbys"] = []
    info = fsmap["filesystems"][0]["mdsmap"]["info"]
    for key in [k for k, daemon in info.items() if daemon["state"] != "up:active"]:
        del info[key]
    result = cephfs_state.analyze(values)
    assert result["risk"] >= 15
    assert "nessun MDS standby" in " ".join(result["messages"])


def test_crush_rule_on_osd_domain_missing_class_and_too_few_hosts():
    values = snapshot_data("healthy")
    assert crush.analyze(values)["risk"] == 0

    def altered(change):
        copy = json.loads(json.dumps({k: values[k] for k in values}))
        for rule in copy["crush_rule_dump"]:
            for step in rule["steps"]:
                change(step)
        return crush.analyze(copy)

    def set_domain(name):
        return lambda step: step.update(type=name) if step["op"].startswith("choose") else None

    result = altered(set_domain("osd"))
    assert result["risk"] == 30
    assert "stesso host" in " ".join(result["messages"])

    result = altered(lambda step: step.update(item_name="default~nvme") if step["op"] == "take" else None)
    assert result["risk"] == 40
    assert "'nvme' non presente" in " ".join(result["messages"])

    # pdu e' un tipo di bucket standard, non un errore
    assert altered(set_domain("pdu"))["risk"] == 0

    copy = json.loads(json.dumps(values))
    for node in copy["crush_tree"]["nodes"]:
        if node.get("type") == "root":
            node["children"] = node["children"][:2]
    result = crush.analyze(copy)
    assert result["risk"] == 40
    assert "2 domini 'host' per pool con size 3" in " ".join(result["messages"])


def test_single_mon_has_no_redundancy():
    result = mon.analyze({"mon_dump": {"mons": [{"rank": 0, "name": "a"}], "quorum": [0]}})
    assert result["risk"] == 30


@pytest.mark.parametrize(
    "overall,when,risk,text",
    [
        ({"19.2.3": 3}, "2026-01-10", 0, "Squid 19.2.3"),
        ({"19.2.3": 3, "19.2.7": 1}, "2026-01-10", 15, "Versioni miste"),
        ({"19.2.3": 3, "20.2.0": 1}, "2026-01-10", 30, "Versioni miste"),
        ({"17.2.7": 3}, "2026-01-10", 20, "fuori supporto"),
        ({"19.2.3": 3}, "2026-12-22", 0, "data gia' passata"),
        ({"99.1.0": 3}, "2026-01-10", 0, "non nota"),
    ],
)
def test_version_mix_and_end_of_life(overall, when, risk, text):
    values = {
        "versions": {"overall": {f"ceph version {number} (abc) x (stable)": n for number, n in overall.items()}},
        "manifest": {"timestamp_utc": f"{when}T08:00:00+00:00"},
    }
    result = version.analyze(values)
    assert result["risk"] == risk
    assert text in " ".join(result["messages"])


def test_muted_check_does_not_count():
    from modules import health

    values = snapshot_data("mds_cache")
    assert health.analyze(values)["risk"] == 30
    for check in values["status"]["health"]["checks"].values():
        check["muted"] = True
    result = health.analyze(values)
    assert result["risk"] == 0
    assert "silenziato" in " ".join(result["messages"])


def test_archived_crashes_are_ignored():
    from modules import crash

    report = {"crash_id": "c1", "entity_name": "osd.1", "timestamp": "2026-12-22T08:00:00Z"}
    assert crash.analyze({"crash": [report]})["risk"] > 0
    assert crash.analyze({"crash": [dict(report, archived="2026-12-22 09:00:00")]})["risk"] == 0


def test_config_written_by_cephadm_is_not_an_override():
    entries = [
        {"section": "client.rgw.x", "name": "rgw_frontends", "value": "beast port=80", "level": "basic"},
        {"section": "mds.x", "name": "mds_join_fs", "value": "x", "level": "basic"},
        {"section": "osd", "mask": "host:h1", "name": "osd_memory_target", "value": "4294967296", "level": "basic"},
    ]
    autotune = {"section": "osd", "mask": "", "name": "osd_memory_target_autotune", "value": "true"}
    assert config.analyze({"config_dump": entries + [autotune]})["risk"] == 0
    # Senza autotune il valore per host l'ha scritto l'operatore.
    assert "osd_memory_target" in " ".join(config.analyze({"config_dump": entries})["messages"])


def _cache(items, taken, uptime, used):
    return {
        "mds_status_by_daemon": {"m1": {"uptime": uptime}},
        "mds_cache_status_by_daemon": {"m1": {"pool": {"items": items, "bytes": used}}},
        "manifest": {"timestamp_utc": f"2026-12-22T{taken}:00+00:00"},
    }


def test_cache_trend_works_without_kubernetes_and_sees_restarts():
    from modules import mds_cache_trend

    def run(points):
        history = [
            {
                "cache_status": p["mds_cache_status_by_daemon"],
                "mds_status": p["mds_status_by_daemon"],
                "manifest": p["manifest"],
            }
            for p in points[:-1]
        ]
        return mds_cache_trend.analyze(points[-1], history)

    gib = 1024**3
    growing = [_cache(100, "08:00", 3600, 3 * gib), _cache(200, "09:00", 7200, 3 * gib)]
    assert run(growing + [_cache(400, "10:00", 10800, 3 * gib)])["risk"] == 70
    # lontano dal limite di memoria: riempimento normale
    assert run(growing + [_cache(400, "10:00", 10800, gib // 4)])["risk"] == 0
    # riavviato da dieci minuti: i punti precedenti non contano
    assert run(growing + [_cache(400, "10:00", 600, 3 * gib)])["risk"] == 0


def test_console_report_puts_problems_first(capsys):
    from core.report import ReportBuilder

    modules = [{"name": "SANO", "risk": 0}, {"name": "LIEVE", "risk": 10}, {"name": "GRAVE", "risk": 60}]
    ReportBuilder(modules, 40).print_console()
    output = capsys.readouterr().out
    assert output.index("[GRAVE] rischio 60") < output.index("[LIEVE]") < output.index("[SANO]")
