import glob
import json
import os
import re
import sys


class DataLoader:
    def __init__(self, base_path):
        self.base_path = base_path

    def _load(self, filename, default=None):
        """Carica un file JSON con gestione robusta degli errori.

        Ritorna `default` (invece di crashare) se il file:
        - non esiste
        - è vuoto
        - è troncato o malformato
        """
        if default is None:
            default = {}

        path = os.path.join(self.base_path, filename)

        if not os.path.exists(path):
            return default

        if os.path.getsize(path) == 0:
            print(f"  [WARN] {filename}: file vuoto, uso default", file=sys.stderr)
            return default

        try:
            with open(path) as f:
                return json.load(f)
        except json.JSONDecodeError as e:
            print(f"  [WARN] {filename}: JSON malformato ({e}), uso default", file=sys.stderr)
            return default
        except OSError as e:
            print(f"  [WARN] {filename}: errore lettura ({e}), uso default", file=sys.stderr)
            return default

    def _load_glob(self, pattern, key_group=1):
        """Carica tutti i file che matchano un pattern glob (es. 'damage_*.json')
        e li ritorna come dizionario {nome_estratto: contenuto}.

        Il nome viene estratto dal filename usando il pattern stesso: la parte
        variabile (dove sta '*') diventa la chiave del dizionario.

        Esempio:
            _load_glob("damage_*.json")
            -> per un file "damage_ccdfs.json" produce {"ccdfs": [...]}

        File vuoti o JSON malformati vengono saltati silenziosamente (con WARN
        su stderr) invece di far fallire l'intero caricamento: coerente con
        _load(), un file per-filesystem mancante non deve bloccare l'analisi
        degli altri filesystem.
        """
        result = {}

        full_pattern = os.path.join(self.base_path, pattern)
        regex = re.escape(pattern).replace(re.escape("*"), "(.+)")

        for filepath in sorted(glob.glob(full_pattern)):
            filename = os.path.basename(filepath)
            match = re.match(regex, filename)
            if not match:
                continue
            name = match.group(key_group)

            if os.path.getsize(filepath) == 0:
                print(f"  [WARN] {filename}: file vuoto, skip", file=sys.stderr)
                continue

            try:
                with open(filepath) as f:
                    result[name] = json.load(f)
            except json.JSONDecodeError as e:
                print(f"  [WARN] {filename}: JSON malformato ({e}), skip", file=sys.stderr)
            except OSError as e:
                print(f"  [WARN] {filename}: errore lettura ({e}), skip", file=sys.stderr)

        return result

    def _quorum_from_mon_status(self, data):
        """Senza quorum mon_dump e quorum_status mancano: si ricavano da mon_status.

        Il collector lo legge dal socket locale dei MON, che risponde anche
        senza quorum. Tra piu' MON vale quello che ne vede di piu'. Se il
        quorum si e' perso a raccolta iniziata, i file raccolti prima
        descrivono ancora un quorum sano: vale mon_status, piu' recente.
        """
        manifest = data["manifest"]
        lost = isinstance(manifest, dict) and manifest.get("no_quorum") is True
        statuses = [
            status
            for status in data["mon_status_by_daemon"].values()
            if isinstance(status, dict) and isinstance(status.get("monmap"), dict)
        ]
        if not statuses or (not lost and (data["mon_dump"] or data["quorum_status"])):
            return
        best = max(statuses, key=lambda status: len(status.get("quorum") or []))
        quorum = best.get("quorum") or []
        data["mon_dump"] = {**best["monmap"], "quorum": quorum}
        data["quorum_status"] = {"quorum": quorum, "monmap": best["monmap"]}

    def load_all(self):
        data = {
            "status": self._load("status.json"),
            "health_detail": self._load("health_detail.json"),
            "osd_tree": self._load("osd_tree.json"),
            "osd_dump": self._load("osd_dump.json"),
            "osd_df": self._load("osd_df.json"),
            "pg_stat": self._load("pg_stat.json"),
            "mon_dump": self._load("mon_dump.json"),
            "mgr_dump": self._load("mgr_dump.json"),
            "pool_detail": self._load("pool_detail.json", default=[]),
            "versions": self._load("versions.json"),
            "config_dump": self._load("config_dump.json", default=[]),
            "balancer": self._load("balancer.json"),
            "crash": self._load("crash.json", default=[]),
            "df": self._load("df_detail.json"),
            "pg_dump": self._load("pg_dump.json"),
            "osd_perf": self._load("osd_perf.json"),
            # FASE 2: nuovi comandi P0 del collector.
            "osd_stat": self._load("osd_stat.json"),
            "osd_df_tree": self._load("osd_df_tree.json"),
            "quorum_status": self._load("quorum_status.json"),
            "mgr_stat": self._load("mgr_stat.json"),
            "osd_perf_sample2": self._load("osd_perf_sample2.json"),
            "manifest": self._load("manifest.json"),
            # FASE 1: file gia' raccolti dal collector e finora non
            # consumati da alcun modulo. Nessun nuovo comando Ceph.
            "pool_autoscale": self._load("pool_autoscale.json"),
            "pool_stats": self._load("pool_stats.json"),
            "osd_blocked_ops": self._load("osd_blocked_ops.json"),
            "pg_dump_stuck": self._load("pg_dump_stuck.json"),
            "progress": self._load("progress.json"),
            "time_sync": self._load("time_sync.json"),
            "mgr_modules": self._load("mgr_modules.json"),
            "crush_dump": self._load("crush_dump.json"),
            "crush_tree": self._load("crush_tree.json"),
            "crush_rule_dump": self._load("crush_rule_dump.json"),
            "crush_class_ls": self._load("crush_class_ls.json"),
            "device_class": self._load("device_class.json"),
            "osd_metadata": self._load("osd_metadata.json"),
            "device_ls": self._load("device_ls.json"),
            "orch_ls": self._load("orch_ls.json"),
            "orch_host_ls": self._load("orch_host_ls.json"),
            "orch_ps": self._load("orch_ps.json"),
            "nfs_cluster_ls": self._load("nfs_cluster_ls.json"),
            # CEPHFS E CSI:
            "fs_ls": self._load("fs_ls.json", default=[]),
            "fs_status": self._load("fs_status.json"),
            "fs_dump": self._load("fs_dump.json"),
            "mds_stat": self._load("mds_stat.json"),
            "auth": self._load("auth.json"),
            "ceph_log": self._load("ceph_log.json", default=[]),
            # MDS DAMAGE / SUBVOLUME INTEGRITY / REPLAY LAG (per-filesystem,
            # per-daemon; ognuno {nome: contenuto}, dict vuoto se assenti)
            "mds_damage_by_fs": self._load_glob("damage_*.json"),
            "subvolumegroup_by_fs": self._load_glob("subvolgroup_*.json"),
            "mds_perf_dump_by_daemon": self._load_glob("mds_perf_dump_*.json"),
            "mds_cache_status_by_daemon": self._load_glob("mds_cache_status_*.json"),
            # uptime del processo, per riconoscere i riavvii anche fuori da Rook
            "mds_status_by_daemon": self._load_glob("mds_status_*.json"),
            # solo quando il cluster non ha quorum (socket locale dei MON)
            "mon_status_by_daemon": self._load_glob("mon_status_*.json"),
            "mds_session_ls_by_daemon": self._load_glob("mds_session_ls_*.json"),
            "mds_blocked_ops_by_daemon": self._load_glob("mds_blocked_ops_*.json"),
            # FASE 2: pool_settings_<pool>.json, uno per pool.
            "pool_settings_by_pool": self._load_glob("pool_settings_*.json"),
            # KUBERNETES (opzionale, dict vuoto se cluster non-rook o kubectl assente)
            "mds_pods_k8s": self._load("mds_pods_k8s.json", default={}),
            "mon_pods_k8s": self._load("mon_pods_k8s.json", default={}),
            "nodes_k8s": self._load("nodes_k8s.json", default={}),
            "events_failedmount_k8s": self._load("events_failedmount_k8s.json", default={}),
            "events_provisioning_k8s": self._load("events_provisioning_k8s.json", default={}),
        }
        self._quorum_from_mon_status(data)
        return data

    def _history_snapshot_dirs(self, history_dir, max_snapshots):
        """Directory snapshot storiche valide, escluso lo snapshot corrente.

        Lo snapshot corrente e' ``self.base_path`` (anche quando non e'
        raggiungibile tramite il symlink ``latest_run``): il confronto usa i
        path reali, non il solo symlink.
        """
        import glob as _glob
        import os as _os

        if not _os.path.isdir(history_dir):
            return []

        current = _os.path.realpath(self.base_path)
        snapshot_dirs = sorted(
            d
            for d in _glob.glob(_os.path.join(history_dir, "*"))
            if _os.path.isdir(d)
            and re.fullmatch(r"20\d{6}_\d{6}$", _os.path.basename(d))
            and _os.path.realpath(d) != current
        )
        return snapshot_dirs[-max_snapshots:]

    def load_history_cache_status(self, history_dir, max_snapshots=5):
        """Carica mds_cache_status_by_daemon E mds_pods_k8s dagli ultimi N
        snapshot storici (esclude lo snapshot corrente, caricato a parte da
        load_all()). Usato da mds_cache_trend.py per il confronto nel tempo.

        Include anche i dati pod k8s per ogni snapshot storico perche' un
        OOM/restart tra due raccolte azzera la cache del daemon: senza
        sapere QUANDO e' avvenuto un restart, un confronto ingenuo tra
        snapshot "prima" e "dopo" un OOM sembra un'oscillazione anche se la
        crescita e' stata monotona dentro ciascun ciclo di vita del
        processo. mds_cache_trend.py usa uptime o startedAt per capire
        quali snapshot appartengono allo stesso "incarnazione" del processo
        prima di giudicare se il trend e' davvero oscillante o solo
        interrotto da un restart.

        history_dir: path a data/history/ (contiene sottocartelle
                     <timestamp>/ con gli stessi file del run corrente)
        Ritorna: lista di dict {"cache_status", "pods_k8s", "mds_status",
                 "manifest"}, ordinata dal piu' vecchio al piu' recente. Snapshot senza
                 dati di cache vengono saltati silenziosamente.
        """
        snapshot_dirs = self._history_snapshot_dirs(history_dir, max_snapshots)

        results = []
        for snap_dir in snapshot_dirs:
            snap_loader = DataLoader(snap_dir)
            cache_status = snap_loader._load_glob("mds_cache_status_*.json")
            if cache_status:
                pods_k8s = snap_loader._load("mds_pods_k8s.json", default={})
                results.append(
                    {
                        "cache_status": cache_status,
                        "pods_k8s": pods_k8s,
                        "mds_status": snap_loader._load_glob("mds_status_*.json"),
                        "manifest": snap_loader._load("manifest.json"),
                    }
                )
        return results

    def load_history_context(self, history_dir, max_snapshots=5):
        """Carica i pochi campi storici usati dalle correlazioni (Fase 3).

        A differenza di load_history_cache_status(), qui servono capacità,
        latenza OSD e stato HEALTH per verificare trend (R16/R20). Caricare
        sempre l'intero snapshot storico sarebbe costoso e inutile.
        Ritorna una lista ordinata dal piu' vecchio al piu' recente.
        """
        import os as _os

        snapshot_dirs = self._history_snapshot_dirs(history_dir, max_snapshots)

        results = []
        for snap_dir in snapshot_dirs:
            snap_loader = DataLoader(snap_dir)
            results.append(
                {
                    "timestamp": _os.path.basename(snap_dir),
                    "df": snap_loader._load("df_detail.json"),
                    "osd_df": snap_loader._load("osd_df.json"),
                    "osd_perf": snap_loader._load("osd_perf.json"),
                    "status": snap_loader._load("status.json"),
                    "manifest": snap_loader._load("manifest.json"),
                }
            )
        return results
