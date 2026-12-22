class ReportBuilder:
    def __init__(self, modules, final_score, diagnosis=None, score_areas=None):
        self.modules = modules
        self.final_score = final_score
        self.diagnosis = diagnosis
        self.score_areas = score_areas

    def print_console(self):
        print("\n=== Ceph Enterprise Weekly Report ===\n")

        # I problemi in cima; a parita' di rischio resta l'ordine dei moduli.
        for m in sorted(self.modules, key=lambda module: -module.get("risk", 0)):
            risk = m.get("risk", 0)
            print(f"[{m['name']}]" + (f" rischio {risk}" if risk else ""))
            for msg in m.get("messages", []):
                print(f"  - {msg}")
            for sug in m.get("suggestions", []):
                print(f"    Suggestion: {sug}")
            print()

        if self.diagnosis:
            self._print_diagnosis()

        if self.score_areas:
            detail = ", ".join(f"{area} {risk}" for area, risk in self.score_areas.items())
            print(f"Rischio per area (la prima pesa per intero, le altre un quarto): {detail}")
        print(f"FINAL SCORE: {self.final_score}/100\n")

    def _print_diagnosis(self):
        """Sezione leggibile delle correlazioni: solo diagnosi, nessuna azione automatica."""
        print("=== CORRELAZIONI (Fase 3 — facts-only) ===\n")
        summary = self.diagnosis.get("summary", {})
        print(
            f"Regole valutate: {self.diagnosis.get('rules_evaluated', 0)}; "
            f"match: {summary.get('matched', 0)}; "
            f"dati insufficienti: {summary.get('insufficient_data', 0)}; "
            f"non applicabili: {summary.get('not_applicable', 0)}; "
            f"errori: {summary.get('errors', 0)}; "
            f"candidati alert: {summary.get('alert_candidates', 0)}\n"
        )

        for item in self.diagnosis.get("correlations", []):
            if item.get("status") in ("not_matched", "not_applicable"):
                continue
            print(
                f"[{item['id']}] {item['title']} — {item['status']} "
                f"(confidence a priori {item.get('confidence', 0):.2f}, "
                f"severity {item.get('severity', '?')})"
            )
            for evidence in item.get("evidence", []):
                print(f"  Evidenza: {evidence}")
            for missing in item.get("missing", []):
                print(f"  Dato mancante: {missing}")
            if item.get("error"):
                print(f"  Errore: {item['error']}")
            if item.get("recommended_action"):
                print(f"  Azione consigliata: {item['recommended_action']}")
            if item.get("runbook"):
                print(f"  Runbook: {item['runbook']}")
            print()
