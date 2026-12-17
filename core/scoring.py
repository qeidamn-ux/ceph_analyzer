class ScoreEngine:
    """
    NOTA — difetto storico corretto qui (ottobre 2026):
    la versione precedente faceva `score = 100 - sum(risk per modulo)`,
    senza alcun cap. Con ~20 moduli attivi bastavano 2-3 segnalazioni
    anche solo moderate e scorrelate (es. un OSD con alert transitorio +
    un pattern "area di attenzione" su cephquotaclient) per sommare oltre
    100 e far collassare lo score a 0/100 — indistinguibile da un
    incidente reale con piu' problemi critici contemporanei (il caso
    agosto 2026: deadlock MDS + OOM standby-replay + mon down).

    Nuovo criterio: il rischio dominante (il piu' alto tra tutti i
    moduli) pesa per intero, gli altri pesano in modo decrescente — un
    secondo problema moderato abbassa lo score ma non lo azzera da solo,
    mentre un problema davvero critico (risk=100 in un modulo) porta
    comunque lo score a 0 indipendentemente dal resto, come e' corretto.
    """

    SECONDARY_WEIGHT = 0.25

    def __init__(self, modules):
        self.modules = modules

    def compute(self):
        risks = sorted(
            (m.get("risk", 0) for m in self.modules if m.get("risk", 0) > 0),
            reverse=True,
        )

        if not risks:
            return 100

        primary, secondary = risks[0], risks[1:]
        deduction = primary + sum(r * self.SECONDARY_WEIGHT for r in secondary)

        return max(round(100 - deduction), 0)
