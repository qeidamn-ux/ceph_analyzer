from core.report import ReportBuilder
from core.scoring import ScoreEngine


def _module(name, risk):
    return {"name": name, "risk": risk, "messages": [], "suggestions": []}


def test_score_without_risks_is_100():
    assert ScoreEngine([_module("a", 0), _module("b", 0)]).compute() == 100


def test_score_primary_is_full_secondary_is_quarter():
    # 35 + 0.25*(15+5) = 40 -> 60/100
    modules = [_module("session", 35), _module("slow", 15), _module("health", 5)]
    assert ScoreEngine(modules).compute() == 60


def test_single_critical_module_zeroes_score():
    assert ScoreEngine([_module("crash", 100), _module("noise", 1)]).compute() == 0


def test_report_prints_modules_and_final_score(capsys):
    modules = [_module("HEALTH", 10)]
    modules[0]["messages"] = ["warn"]
    modules[0]["suggestions"] = ["fix"]

    ReportBuilder(modules, 90).print_console()
    out = capsys.readouterr().out

    assert "[HEALTH]" in out
    assert "warn" in out
    assert "Suggestion: fix" in out
    assert "FINAL SCORE: 90/100" in out
