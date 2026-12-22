"""Punteggio 0-100 del cluster a partire dal rischio dei moduli.

Due difetti storici, entrambi corretti:

- somma dei rischi senza limite: bastavano 2-3 segnalazioni moderate per
  arrivare a 0, come con un incidente vero. Per questo il rischio dominante
  pesa per intero e gli altri un quarto;
- stesso guasto contato piu' volte: un solo OSD giu' lo vedono HEALTH, OSD,
  PG, RECOVERY, CLUSTER STATE e CEPH LOG, e ognuno abbassava il punteggio. Ora
  i moduli sono raggruppati per area e di ogni area conta solo il rischio piu'
  alto.

Limite noto: due guasti indipendenti nella stessa area contano come uno. I
messaggi dei moduli li riportano comunque entrambi.
"""

MODULE_AREAS = {
    "HEALTH": "salute",
    "OSD": "dati",
    "PG": "dati",
    "RECOVERY / BLOCKED OPS": "dati",
    "CLUSTER STATE / OSD STAT": "dati",
    "RADOS": "spazio",
    "CAPACITY / AUTOSCALER": "spazio",
    "BLUESTORE SLOW OPS": "prestazioni",
    "PERFORMANCE": "prestazioni",
    "HARDWARE / DEVICE CLASS": "prestazioni",
    "CEPHFS": "cephfs",
    "CEPHFS STATE / CLIENTS": "cephfs",
    "CSI CephFS": "cephfs",
    "MDS": "cephfs",
    "MDS DAMAGE / SUBVOLUME INTEGRITY": "cephfs",
    "MDS LOCK DEADLOCK": "cephfs",
    "MDS REPLAY LAG": "cephfs",
    "MDS CACHE TREND": "cephfs",
    "MDS SESSION ANOMALY": "cephfs",
    "MDS PODS (Kubernetes)": "cephfs",
    "MON": "mon",
    "MON SCHEDULING (Kubernetes)": "mon",
    "CLOCK / QUORUM": "mon",
    "MGR": "gestione",
    "ORCHESTRATOR / MGR MODULES": "gestione",
    "POOL": "configurazione",
    "POOL SETTINGS / SCRUB": "configurazione",
    "CRUSH / TOPOLOGY": "configurazione",
    "CONFIG": "configurazione",
    "VERSION": "configurazione",
    "BALANCER": "configurazione",
    "CRASH": "eventi",
    "CEPH LOG / EVENTS": "eventi",
}


class ScoreEngine:
    SECONDARY_WEIGHT = 0.25

    def __init__(self, modules):
        self.modules = modules

    def areas(self):
        """Rischio per area: {area: rischio piu' alto}, solo se maggiore di 0.

        Un modulo che copre piu' aree (HEALTH) le dichiara in 'areas'. Un
        modulo non elencato in MODULE_AREAS fa area a se'.
        """
        result = {}
        for module in self.modules:
            name = module.get("name", "?")
            risks = module.get("areas") or {MODULE_AREAS.get(name, name): module.get("risk", 0)}
            for area, risk in risks.items():
                if risk > result.get(area, 0):
                    result[area] = risk
        return result

    def compute(self):
        risks = sorted(self.areas().values(), reverse=True)
        if not risks:
            return 100

        deduction = risks[0] + sum(risk * self.SECONDARY_WEIGHT for risk in risks[1:])
        return max(round(100 - deduction), 0)
