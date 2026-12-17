#!/usr/bin/env bash
# ==============================================================================
# CEPH DATA COLLECTION v8.9
#
# Schedulazione: NON va messa qui dentro. Aggiungere al crontab dell'utente:
#     0 7 * * * /percorso/assoluto/collect.sh
#
# CHANGELOG rispetto a v8.6 (base COLLECT_CMDS unico, mantenuta invariata):
#   - detect_ceph(): aggiunto metodo kubectl + rook-ceph-tools (rook-ceph su
#     Kubernetes, nessun binario/CLI ceph nativo sull'host)
#   - Nuovo blocco per-filesystem/per-daemon MDS: damage list, subvolume
#     group, perf dump, cache status (per ogni daemon del fs), session ls
#     (solo daemon attivo) — alimenta i moduli mds_damage, mds_replay_lag,
#     mds_cache_trend, mds_session_anomaly
#   - Nuovo blocco opzionale: stato pod Kubernetes dei daemon MDS (solo se
#     kubectl disponibile) — alimenta il modulo mds_pods
#
# CHANGELOG hardening (sempre 8.9):
#   - timeout configurabile per ogni comando Ceph/kubectl (CMD_TIMEOUT) e per
#     SCP (SCP_TIMEOUT), così una raccolta non resta appesa;
#   - flock non bloccante su .collect.lock: due cron sovrapposti non scrivono
#     lo stesso snapshot;
#   - auth.json redatto (key/secret/token/password) prima del packaging;
#   - manifest.json con esito comandi, versione Ceph e sha256 dei file + file
#     .sha256 sidecar dell'archivio, trasferito insieme al tar.
#
# CHANGELOG Fase 2 (sempre 8.9):
#   - nuovi comandi P0: osd df tree, osd stat, quorum_status, mgr stat e
#     impostazioni di ogni pool (pool_settings_<pool>.json);
#   - manifest con timestamp_utc, health_prev/health_now e sample_interval;
#   - SAMPLE_INTERVAL opzionale: secondo campione di osd_perf per distinguere
#     un picco transitorio da un degrado progressivo (0 = disattivato).
# ==============================================================================
set -euo pipefail

# Configurazione locale facoltativa (destinazione SCP, timeout, leader...):
# collect.conf accanto allo script, escluso da git. Vedi collect.conf.example.
# Nel file usare la forma VAR="${VAR-valore}" cosi' una variabile passata da
# ambiente (cron, riga di comando) vince sul file.
COLLECT_CONF="${COLLECT_CONF:-$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/collect.conf}"
if [[ -r "$COLLECT_CONF" ]]; then
    # shellcheck source=/dev/null
    . "$COLLECT_CONF"
fi

# Rispetta il PATH del chiamante (wrapper/test) e aggiunge i percorsi standard.
export PATH="${PATH:-}:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/root/.local/bin"

# Hardening: nessun comando puo' bloccare indefinitamente la raccolta.
CMD_TIMEOUT="${CMD_TIMEOUT:-30}"
SCP_TIMEOUT="${SCP_TIMEOUT:-120}"
# Secondo campione di 'osd perf' dopo N secondi. 0 disattiva il campione
# (comportamento predefinito, identico alle release precedenti).
SAMPLE_INTERVAL="${SAMPLE_INTERVAL:-0}"

# Esito di ogni comando, usato per manifest.json.
declare -A CMD_RESULTS=()

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

# Modalità determinata SUBITO: in manual vogliamo l'output a terminale
# (serve a copia-incolla), in online va nel log (cron, nessun terminale).
MODE="online"
if [[ "${1:-}" == "--manual" ]]; then
    MODE="manual"
fi

LOG_FILE="$SCRIPT_DIR/collect.log"
LOCK_FILE="$SCRIPT_DIR/.collect.lock"
LOG_MAX_BYTES="${LOG_MAX_BYTES:-5242880}"
if [[ "$MODE" == "online" ]]; then
    # Rotazione semplice: oltre LOG_MAX_BYTES (5 MiB) si tiene una copia .1
    if [[ -f "$LOG_FILE" ]] && (( $(stat -c %s "$LOG_FILE" 2>/dev/null || echo 0) > LOG_MAX_BYTES )); then
        mv -f "$LOG_FILE" "$LOG_FILE.1"
    fi
    exec >> "$LOG_FILE" 2>&1
fi

acquire_lock() {
    if ! command -v flock >/dev/null 2>&1; then
        echo "WARN: flock non disponibile, lock disabilitato"
        return 0
    fi
    exec 9>>"$LOCK_FILE"
    if ! flock -n 9; then
        echo "SKIP: una raccolta e' gia' in corso (lock: $LOCK_FILE)"
        return 1
    fi
    return 0
}

if ! acquire_lock; then
    exit 0
fi

echo ""
echo "====== $(date '+%Y-%m-%d %H:%M:%S') ======"

HISTORY_DIR="$SCRIPT_DIR/data/history"
LATEST_LINK="$SCRIPT_DIR/data/latest_run"
TIMESTAMP=$(date +%Y%m%d_%H%M%S)
OUT_DIR="$HISTORY_DIR/$TIMESTAMP"

KEEP_DAYS=30

# Destinazione SCP: nessun default nel codice (va in collect.conf o in
# ambiente). Vuota = archivio lasciato solo in locale.
SCP_DEST="${SCP_DEST:-}"
SCP_USER="${SCP_USER:-}"
SCP_KEY="${SCP_KEY:-${HOME}/.ssh/id_ed25519}"
SCP_PORT="${SCP_PORT:-22}"
# SCP_DEST può essere "host:/path" oppure "user@host:/path"; senza utente
# e senza SCP_USER scp usa l'utente corrente.
if [[ "$SCP_DEST" == *"@"* || -z "$SCP_USER" ]]; then
    SCP_TARGET="${SCP_DEST%/}/"
else
    SCP_TARGET="${SCP_USER}@${SCP_DEST%/}/"
fi

# Collector su piu' host (cephadm: host con label _admin). Con
# SOLO_SE_LEADER=1 raccoglie solo l'host che ospita il MON leader del
# quorum: lo stesso cron su node01/02/03 produce UNA raccolta e, se node01 e'
# spento, la fa node02. Default 0 (comportamento storico).
SOLO_SE_LEADER="${SOLO_SE_LEADER:-0}"

# Namespace rook-ceph, sovrascrivibile via variabile d'ambiente se il
# cliente usa un namespace diverso dal default
ROOK_NAMESPACE="${ROOK_NAMESPACE:-rook-ceph}"

# ------------------------------------------------------------------------------
# LISTA COMANDI CONDIVISA (unica fonte per online e manual)
# Formato entry:  "outfile.json|argomenti ceph"    (il '-f json' viene aggiunto)
# Le righe "#Sezione" sono soltanto intestazioni.
# ------------------------------------------------------------------------------
COLLECT_CMDS=(
    "#Core Status"
    "status.json|-s"
    "health_detail.json|health detail"
    "osd_tree.json|osd tree"
    "osd_dump.json|osd dump"
    "osd_df.json|osd df"
    "osd_stat.json|osd stat"
    "pg_stat.json|pg stat"
    "mon_dump.json|mon dump"
    "quorum_status.json|quorum_status"
    "mgr_dump.json|mgr dump"
    "mgr_stat.json|mgr stat"
    "pool_detail.json|osd pool ls detail"
    "versions.json|versions"
    "config_dump.json|config dump"
    "balancer.json|balancer status"
    "crash.json|crash ls"

    "#Capacity (per-pool)"
    "df_detail.json|df detail"
    "pool_autoscale.json|osd pool autoscale-status"
    "pool_stats.json|osd pool stats"
    "osd_df_tree.json|osd df tree"

    "#Performance / PG"
    "pg_dump.json|pg dump"
    "osd_perf.json|osd perf"
    "osd_blocked_ops.json|osd blocked-by"
    "pg_dump_stuck.json|pg dump_stuck"

    "#Recovery / Cluster ops"
    "time_sync.json|time-sync-status"
    "mgr_modules.json|mgr module ls"

    "#CRUSH Map Analysis"
    "crush_dump.json|osd crush dump"
    "crush_tree.json|osd crush tree"
    "crush_rule_dump.json|osd crush rule dump"
    "crush_class_ls.json|osd crush class ls"
    "device_class.json|osd crush tree --show-shadow"
    "ec_profiles.json|osd erasure-code-profile ls"

    "#Hardware / Devices"
    "osd_metadata.json|osd metadata"
    "device_ls.json|device ls"

    # I comandi 'orch' funzionano solo su cephadm; altrove falliscono
    # con grazia (run_cmd ignora l'errore e prosegue).
    "#Orchestrator"
    "orch_ls.json|orch ls"
    "orch_host_ls.json|orch host ls"
    "orch_ps.json|orch ps"

    "#CephFS / MDS"
    "fs_status.json|fs status"
    "fs_ls.json|fs ls"
    "mds_stat.json|mds stat"
    "mds_dump.json|mds dump"
    "fs_dump.json|fs dump"

    # 'nfs cluster ls' richiede il modulo mgr 'nfs' attivo;
    # altrimenti output vuoto / errore ignorato.
    "#NFS"
    "nfs_cluster_ls.json|nfs cluster ls"

    "#Authentication"
    "auth.json|auth ls"

    "#Logs"
    "ceph_log.json|log last 2000"
)

run_timeout() {
    # Primo argomento: secondi. Se timeout non esiste si esegue il comando
    # direttamente (comportamento legacy), senza interrompere la raccolta.
    # NB: deve essere definita PRIMA di detect_ceph(), che la usa per i
    # metodi kubectl/podman/docker (prima era definita dopo: quei metodi
    # fallivano sempre con "run_timeout: command not found").
    local seconds="$1"; shift
    if command -v timeout >/dev/null 2>&1; then
        timeout "$seconds" "$@"
    else
        "$@"
    fi
}

ceph_cmd_works() {
    # Un metodo e' valido solo se il comando risponde davvero al cluster.
    # Senza questa prova un 'ceph' installato senza keyring admin (o un
    # container ceph-<fsid>-osd/crash di cephadm, che non ha client.admin)
    # veniva accettato: ogni comando falliva, lo snapshot vuoto diventava
    # latest_run e veniva spedito via SCP.
    run_timeout "$CMD_TIMEOUT" "$@" fsid >/dev/null 2>&1
}

detect_ceph() {
    # 1. Bare Metal
    if command -v ceph >/dev/null 2>&1 && ceph_cmd_works ceph; then
        CEPH_CMD=("ceph"); return 0
    fi

    # 2. Cephadm
    if command -v cephadm >/dev/null 2>&1 && ceph_cmd_works cephadm shell -- ceph; then
        CEPH_CMD=("cephadm" "shell" "--" "ceph"); return 0
    fi

    # 3. Rook-Ceph su Kubernetes (rook-ceph-tools) — nessun binario/CLI ceph
    #    nativo sull'host, tutto va instradato via kubectl exec
    if command -v kubectl >/dev/null 2>&1; then
        if run_timeout "$CMD_TIMEOUT" kubectl get deploy -n "$ROOK_NAMESPACE" rook-ceph-tools >/dev/null 2>&1; then
            if ceph_cmd_works kubectl exec -n "$ROOK_NAMESPACE" deploy/rook-ceph-tools -- ceph; then
                CEPH_CMD=("kubectl" "exec" "-n" "$ROOK_NAMESPACE" "deploy/rook-ceph-tools" "--" "ceph")
                return 0
            fi
        fi
    fi

    # 4. Podman Auto-detect
    if command -v podman >/dev/null 2>&1; then
        CID=$(run_timeout "$CMD_TIMEOUT" podman ps --format "{{.Names}}" | grep ceph | head -n1 || true)
        if [[ -n "$CID" ]] && ceph_cmd_works podman exec "$CID" ceph; then CEPH_CMD=("podman" "exec" "$CID" "ceph"); return 0; fi
    fi

    # 5. Docker Auto-detect
    if command -v docker >/dev/null 2>&1; then
        CID=$(run_timeout "$CMD_TIMEOUT" docker ps --format "{{.Names}}" | grep ceph | head -n1 || true)
        if [[ -n "$CID" ]] && ceph_cmd_works docker exec "$CID" ceph; then CEPH_CMD=("docker" "exec" "$CID" "ceph"); return 0; fi
    fi

    echo "ERRORE: Ambiente Ceph non rilevato o senza accesso admin ('ceph fsid' fallito con ogni metodo)."
    echo "  Su cephadm eseguire collect.sh su un host con label _admin (keyring client.admin in /etc/ceph)."
    echo "  Metodi provati: ceph binario, cephadm, kubectl+rook-ceph-tools (ns=$ROOK_NAMESPACE), podman, docker"
    exit 1
}

leader_check() {
    # Esce (0) se questo host non e' il leader del quorum MON.
    [[ "$SOLO_SE_LEADER" == "1" ]] || return 0
    local leader me
    leader=$(run_timeout "$CMD_TIMEOUT" "${CEPH_CMD[@]}" quorum_status -f json 2>/dev/null | python3 -c \
      "import json,sys
try:
    print(json.load(sys.stdin).get('quorum_leader_name', ''))
except Exception:
    pass" 2>/dev/null || true)
    me=$(hostname -s 2>/dev/null || hostname)
    if [[ -z "$leader" ]]; then
        echo "WARN: leader del quorum non leggibile, raccolta eseguita comunque su $me"
        return 0
    fi
    if [[ "$leader" != "$me" ]]; then
        echo "SKIP: SOLO_SE_LEADER=1 e il leader del quorum e' $leader (questo host: $me)"
        exit 0
    fi
    echo "Leader del quorum: $me (SOLO_SE_LEADER=1)"
}

if [[ "$MODE" == "online" ]]; then
    detect_ceph
    leader_check
    CMD_STR="${CEPH_CMD[*]}"
else
    CEPH_CMD=("ceph")
    CMD_STR="ceph"
fi

# Creata solo dopo il rilevamento: se nessun metodo risponde non resta una
# cartella vuota nello storico.
mkdir -p "$OUT_DIR"

record_result() {
    CMD_RESULTS["$1"]="$2"
}

valid_json() {
    # Alcuni comandi rispondono con exit 0 ma senza JSON (es. 'mds dump' su
    # Squid senza CephFS): il file verrebbe poi segnalato come malformato.
    [[ -s "$1" ]] || return 0
    python3 -c 'import json,sys; json.load(open(sys.argv[1]))' "$1" 2>/dev/null
}

run_cmd() {
    local outfile="$1"; shift
    if run_timeout "$CMD_TIMEOUT" "${CEPH_CMD[@]}" "$@" -f json \
        > "$OUT_DIR/$outfile" 2>/dev/null; then
        if ! valid_json "$OUT_DIR/$outfile"; then
            rm -f "$OUT_DIR/$outfile"
            echo "WARN $outfile (output non JSON, file scartato)"
            record_result "$outfile" "invalid_json"
            return 0
        fi
        echo "OK  $outfile"
        record_result "$outfile" "ok"
    else
        # comando fallito: l'output parziale (es. 'mds dump' su Squid, che esce
        # con errore dopo aver scritto testo) non va lasciato come JSON rotto
        valid_json "$OUT_DIR/$outfile" || rm -f "$OUT_DIR/$outfile"
        echo "WARN $outfile (errore o timeout ${CMD_TIMEOUT}s ignorato)"
        record_result "$outfile" "warn"
    fi
}

# Comandi con output json nativo (NON accettano '-f json')
run_special() {
    local outfile="$1"; shift
    if run_timeout "$CMD_TIMEOUT" "${CEPH_CMD[@]}" "$@" \
        > "$OUT_DIR/$outfile" 2>/dev/null; then
        echo "OK  $outfile"
        record_result "$outfile" "ok"
    else
        # comando fallito: l'output parziale (es. 'mds dump' su Squid, che esce
        # con errore dopo aver scritto testo) non va lasciato come JSON rotto
        valid_json "$OUT_DIR/$outfile" || rm -f "$OUT_DIR/$outfile"
        echo "WARN $outfile (errore o timeout ${CMD_TIMEOUT}s ignorato)"
        record_result "$outfile" "warn"
    fi
}

cleanup_history() {
    if [[ -d "$HISTORY_DIR" ]]; then
        echo "Pulizia snapshot più vecchi di $KEEP_DAYS giorni..."
        find "$HISTORY_DIR" -maxdepth 1 -type d -name "20*" -mtime +$KEEP_DAYS -exec rm -rf {} \; 2>/dev/null || true
        # Anche tar e checksum devono seguire la retention, altrimenti
        # restano sul disco anche dopo la rimozione dello snapshot.
        find "$HISTORY_DIR" -maxdepth 1 -type f \
            \( -name "ceph_snapshot_*.tar.gz" -o -name "ceph_snapshot_*.tar.gz.sha256" \) \
            -mtime +$KEEP_DAYS -delete 2>/dev/null || true
        local count
        count=$(find "$HISTORY_DIR" -maxdepth 1 -type d -name "20*" | wc -l)
        echo "Snapshot totali nello storico: $count"
    fi
}

refresh_latest_link() {
    # data/latest_run può essere un symlink (gestione normale) oppure una
    # directory reale vuota (release appena installata): in entrambi i casi
    # va sostituito, non creato dentro. 'rm -f' su una directory fallisce
    # e con 'set -e' interrompe la raccolta online.
    if [[ -L "$LATEST_LINK" || -f "$LATEST_LINK" ]]; then
        rm -f "$LATEST_LINK"
    elif [[ -d "$LATEST_LINK" ]]; then
        rm -rf "$LATEST_LINK"
    fi
    ln -s "history/$1" "$LATEST_LINK"
}

sanitize_auth_file() {
    # 'ceph auth ls -f json' include la chiave segreta in campo 'key'.
    # Il report usa solo entity/caps, quindi possiamo rimuovere i segreti
    # prima che lo snapshot venga tar-izzato e spedito via SCP.
    local auth_file="$OUT_DIR/auth.json"
    [[ -s "$auth_file" ]] || return 0

    python3 - "$auth_file" <<'PY'
import json
import sys

SENSITIVE = {
    "key", "keyring", "secret", "token", "password", "passphrase",
    "private_key", "api_key",
}


def scrub(value):
    if isinstance(value, dict):
        return {
            name: ("<redacted>" if str(name).lower() in SENSITIVE else scrub(item))
            for name, item in value.items()
        }
    if isinstance(value, list):
        return [scrub(item) for item in value]
    return value


path = sys.argv[1]
try:
    with open(path) as handle:
        payload = json.load(handle)
except (OSError, ValueError) as exc:
    # Se non e' JSON valido non possiamo garantire che non contenga segreti:
    # lo sostituiamo con un documento sicuro e vuoto.
    print(f"WARN auth.json non analizzabile ({exc}), contenuto rimosso", file=sys.stderr)
    payload = {"auth_dump": []}

with open(path, "w") as handle:
    json.dump(scrub(payload), handle)
PY
    echo "OK  auth.json (segreti redatti)"
}

collect_pool_settings() {
    # 'osd pool get <pool> all' e' supportato da Reef/Squid. Un pool con
    # nome contenente caratteri speciali viene salvato con un nome file
    # sanitizzato; il nome reale resta dentro il JSON come 'pool_name'.
    local pool_file="$OUT_DIR/pool_detail.json"
    [[ -s "$pool_file" ]] || return 0

    local pools
    pools=$(python3 - "$pool_file" <<'PY'
import json
import sys

try:
    with open(sys.argv[1]) as handle:
        pools = json.load(handle)
except (OSError, ValueError):
    pools = []
if isinstance(pools, dict):
    pools = pools.get("pools", [])
if not isinstance(pools, list):
    pools = []
for pool in pools:
    name = pool.get("pool_name", pool.get("name")) if isinstance(pool, dict) else pool
    if isinstance(name, str) and name:
        print(name)
PY
) || return 0
    [[ -n "$pools" ]] || return 0

    echo ""
    echo "[ Pool Settings ]"
    local pool safe outfile tmpfile
    while IFS= read -r pool; do
        [[ -n "$pool" ]] || continue
        safe=$(printf '%s' "$pool" | tr -c '[:alnum:]._-' '_')
        outfile="pool_settings_${safe}.json"
        tmpfile="$OUT_DIR/.${outfile}.tmp"

        if run_timeout "$CMD_TIMEOUT" "${CEPH_CMD[@]}" osd pool get "$pool" all -f json \
            > "$tmpfile" 2>/dev/null; then
            python3 - "$tmpfile" "$OUT_DIR/$outfile" "$pool" <<'PY'
import json
import sys

try:
    with open(sys.argv[1]) as handle:
        text = handle.read()
    payload = json.loads(text)
except (OSError, ValueError):
    # 'osd pool get all' puo' rispondere in testo anche con -f json:
    # conserva le righe 'chiave: valore' invece di perdere le impostazioni.
    payload = {}
    for line in text.splitlines() if "text" in locals() else []:
        if ":" not in line:
            continue
        key, value = line.split(":", 1)
        key = key.strip().replace(" ", "_")
        if key:
            payload[key] = value.strip()
if isinstance(payload, dict):
    payload["pool_name"] = sys.argv[3]
else:
    payload = {"pool_name": sys.argv[3], "settings": payload}
with open(sys.argv[2], "w") as handle:
    json.dump(payload, handle)
PY
            rm -f "$tmpfile"
            echo "OK  $outfile"
            record_result "$outfile" "ok"
        else
            rm -f "$tmpfile"
            echo "WARN $outfile (osd pool get all non riuscito)"
            record_result "$outfile" "warn"
        fi
    done <<< "$pools"
}

collect_perf_sample() {
    # 0 (default) mantiene il comportamento storico: un solo campione.
    if [[ ! "$SAMPLE_INTERVAL" =~ ^[0-9]+$ ]] || (( SAMPLE_INTERVAL == 0 )); then
        return 0
    fi
    echo ""
    echo "[ Secondo campione osd_perf tra ${SAMPLE_INTERVAL}s ]"
    run_timeout "$((SAMPLE_INTERVAL + 5))" sleep "$SAMPLE_INTERVAL" || true
    run_cmd "osd_perf_sample2.json" osd perf
}

write_manifest() {
    local manifest="$OUT_DIR/manifest.json"
    local key

    COLLECT_RESULTS=$(
        if ((${#CMD_RESULTS[@]})); then
            for key in "${!CMD_RESULTS[@]}"; do
                printf '%s\t%s\n' "$key" "${CMD_RESULTS[$key]}"
            done | sort
        fi
    )
    export COLLECT_RESULTS

    python3 - "$OUT_DIR" "$TIMESTAMP" "$CMD_STR" "$manifest" \
        "$LATEST_LINK/status.json" "$SAMPLE_INTERVAL" <<'PY'
import datetime
import hashlib
import json
import os
import sys

out_dir, timestamp, ceph_cmd, manifest_path, prev_health_file, sample_interval = sys.argv[1:7]

commands = {}
for line in os.environ.get("COLLECT_RESULTS", "").splitlines():
    parts = line.split("\t", 1)
    if len(parts) == 2:
        commands[parts[0]] = parts[1]

ceph_version = "unknown"
try:
    with open(os.path.join(out_dir, "versions.json")) as handle:
        versions = json.load(handle)
    overall = versions.get("overall", {}) if isinstance(versions, dict) else {}
    if isinstance(overall, dict) and overall:
        ceph_version = next(iter(overall))
except (OSError, ValueError, TypeError):
    pass


def health_status(path):
    """Stato HEALTH_* da uno snapshot; None se il file non e' valido."""
    try:
        with open(path) as handle:
            payload = json.load(handle)
        health = payload.get("health", {}) if isinstance(payload, dict) else {}
        value = health.get("status") if isinstance(health, dict) else None
        return value if isinstance(value, str) else None
    except (OSError, ValueError, TypeError):
        return None


health_now = health_status(os.path.join(out_dir, "status.json"))
health_prev = health_status(prev_health_file)

try:
    # TIMESTAMP e' l'ora LOCALE (date +%Y%m%d_%H%M%S): va convertita, non
    # etichettata come UTC (in Italia sbagliava di 1-2 ore).
    timestamp_utc = datetime.datetime.strptime(
        timestamp, "%Y%m%d_%H%M%S"
    ).astimezone(datetime.timezone.utc).isoformat()
except ValueError:
    timestamp_utc = None

try:
    interval_seconds = int(sample_interval)
except (TypeError, ValueError):
    interval_seconds = 0

files = {}
for name in sorted(os.listdir(out_dir)):
    path = os.path.join(out_dir, name)
    if not os.path.isfile(path) or name == "manifest.json" or name.startswith("."):
        continue
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(65536), b""):
            digest.update(chunk)
    files[name] = {"sha256": digest.hexdigest(), "size": os.path.getsize(path)}

manifest = {
    "framework_version": "8.9",
    "timestamp": timestamp,
    "timestamp_utc": timestamp_utc,
    "health_prev": health_prev,
    "health_now": health_now,
    "sample_interval_seconds": interval_seconds,
    "ceph_command": ceph_cmd,
    "ceph_version": ceph_version,
    "commands": commands,
    "files": files,
    "notes": (
        "auth.json redatto; checksum dell'archivio nel file .sha256 sidecar; "
        "health_prev letto dal link latest_run prima dell'aggiornamento"
    ),
}
with open(manifest_path, "w") as handle:
    json.dump(manifest, handle, indent=2, sort_keys=True)
PY
    echo "OK  manifest.json"
}

package_and_send() {
    local src_dir="$1"
    local tar_name="ceph_snapshot_${TIMESTAMP}.tar.gz"
    local tar_path
    tar_path="$(dirname "$src_dir")/$tar_name"

    echo ""
    echo "=================================================="
    echo "[ Packaging ]"
    echo "Creazione archivio: $tar_path"
    tar -czf "$tar_path" -C "$(dirname "$src_dir")" "$(basename "$src_dir")"
    local size
    size=$(du -sh "$tar_path" | cut -f1)
    echo "OK  $tar_name  ($size)"

    # Checksum sidecar in formato compatibile con 'sha256sum -c'.
    local checksum_name="${tar_name}.sha256"
    local checksum_path="${tar_path}.sha256"
    (
        cd "$(dirname "$tar_path")"
        sha256sum "$tar_name" > "$checksum_name"
    )
    local checksum
    checksum=$(cut -d' ' -f1 "$checksum_path")
    echo "OK  $checksum_name  ($checksum)"

    echo ""
    echo "[ Trasferimento SCP ]"
    if [[ -z "$SCP_DEST" ]]; then
        echo "SKIP SCP_DEST vuoto: archivio lasciato in locale ($tar_path)"
        return 0
    fi
    local scp_opts=(-P "$SCP_PORT" -i "$SCP_KEY" -o StrictHostKeyChecking=accept-new -o BatchMode=yes)
    local dest="$SCP_TARGET"
    echo "Invio: $tar_path + $checksum_name  ->  $dest"

    if run_timeout "$SCP_TIMEOUT" scp "${scp_opts[@]}" "$tar_path" "$checksum_path" "$dest"; then
        echo "OK  Trasferimento completato"
        echo "File remoti: ${dest}${tar_name}, ${dest}${checksum_name}"
    else
        echo "ERRORE  Trasferimento SCP fallito (exit $?)"
        echo "I file sono disponibili localmente in: $tar_path e $checksum_path"
        return 1
    fi
}

# ------------------------------------------------------------------------------
# BLOCCO MDS PER-FILESYSTEM / PER-DAEMON (facoltativo rispetto a COLLECT_CMDS
# perché i nomi file dipendono dai filesystem/daemon effettivamente presenti,
# non sono statici come nel resto della lista)
# ------------------------------------------------------------------------------
collect_mds_per_fs_data() {
    echo ""
    echo "[ MDS Damage / Subvolume Integrity / Replay Lag ]"

    FS_NAMES=$(run_timeout "$CMD_TIMEOUT" "${CEPH_CMD[@]}" fs ls -f json 2>/dev/null | python3 -c \
      "import json,sys
try:
    data=json.load(sys.stdin)
    print('\n'.join(f['name'] for f in data))
except Exception:
    pass" 2>/dev/null || true)

    for fs in $FS_NAMES; do
        if run_timeout "$CMD_TIMEOUT" "${CEPH_CMD[@]}" tell "mds.${fs}:0" damage ls -f json > "$OUT_DIR/damage_${fs}.json" 2>/dev/null; then
            echo "OK  damage_${fs}.json"
            record_result "damage_${fs}.json" "ok"
        else
            echo "WARN damage_${fs}.json (errore o timeout ignorato)"
            record_result "damage_${fs}.json" "warn"
        fi

        if run_timeout "$CMD_TIMEOUT" "${CEPH_CMD[@]}" fs subvolumegroup ls "$fs" -f json > "$OUT_DIR/subvolgroup_${fs}.json" 2>/dev/null; then
            echo "OK  subvolgroup_${fs}.json"
            record_result "subvolgroup_${fs}.json" "ok"
        else
            echo "WARN subvolgroup_${fs}.json (errore o timeout ignorato)"
            record_result "subvolgroup_${fs}.json" "warn"
        fi

        MDS_DAEMONS=$(run_timeout "$CMD_TIMEOUT" "${CEPH_CMD[@]}" fs status "$fs" -f json 2>/dev/null | python3 -c \
          "import json,sys
try:
    data=json.load(sys.stdin)
    names=[m.get('name') for m in data.get('mdsmap', []) if m.get('name')]
    print('\n'.join(names))
except Exception:
    pass" 2>/dev/null || true)

        for mds_daemon in $MDS_DAEMONS; do
            if run_timeout "$CMD_TIMEOUT" "${CEPH_CMD[@]}" tell "mds.${mds_daemon}" perf dump -f json \
                > "$OUT_DIR/mds_perf_dump_${mds_daemon}.json" 2>/dev/null; then
                echo "OK  mds_perf_dump_${mds_daemon}.json"
                record_result "mds_perf_dump_${mds_daemon}.json" "ok"
            else
                echo "WARN mds_perf_dump_${mds_daemon}.json (errore o timeout ignorato)"
                record_result "mds_perf_dump_${mds_daemon}.json" "warn"
            fi

            if run_timeout "$CMD_TIMEOUT" "${CEPH_CMD[@]}" tell "mds.${mds_daemon}" cache status -f json \
                > "$OUT_DIR/mds_cache_status_${mds_daemon}.json" 2>/dev/null; then
                echo "OK  mds_cache_status_${mds_daemon}.json"
                record_result "mds_cache_status_${mds_daemon}.json" "ok"
            else
                echo "WARN mds_cache_status_${mds_daemon}.json (errore o timeout ignorato)"
                record_result "mds_cache_status_${mds_daemon}.json" "warn"
            fi
        done

        # session ls: solo sul/i daemon ATTIVO/I (lo standby-replay non
        # gestisce sessioni client proprie)
        ACTIVE_MDS_DAEMONS=$(run_timeout "$CMD_TIMEOUT" "${CEPH_CMD[@]}" fs status "$fs" -f json 2>/dev/null | python3 -c \
          "import json,sys
try:
    data=json.load(sys.stdin)
    names=[m.get('name') for m in data.get('mdsmap', [])
           if m.get('name') and m.get('state','')=='active']
    print('\n'.join(names))
except Exception:
    pass" 2>/dev/null || true)

        for mds_daemon in $ACTIVE_MDS_DAEMONS; do
            if run_timeout "$CMD_TIMEOUT" "${CEPH_CMD[@]}" tell "mds.${mds_daemon}" session ls -f json \
                > "$OUT_DIR/mds_session_ls_${mds_daemon}.json" 2>/dev/null; then
                echo "OK  mds_session_ls_${mds_daemon}.json"
                record_result "mds_session_ls_${mds_daemon}.json" "ok"
            else
                echo "WARN mds_session_ls_${mds_daemon}.json (errore o timeout ignorato)"
                record_result "mds_session_ls_${mds_daemon}.json" "warn"
            fi

            # dump_blocked_ops: rileva richieste bloccate da tempo anomalo
            # (deadlock nella macchina a stati dei lock), non solo il volume
            # di scrittura o il trim del journal — vedi mds_lock_deadlock.py
            if run_timeout "$CMD_TIMEOUT" "${CEPH_CMD[@]}" tell "mds.${mds_daemon}" dump_blocked_ops -f json \
                > "$OUT_DIR/mds_blocked_ops_${mds_daemon}.json" 2>/dev/null; then
                echo "OK  mds_blocked_ops_${mds_daemon}.json"
                record_result "mds_blocked_ops_${mds_daemon}.json" "ok"
            else
                echo "WARN mds_blocked_ops_${mds_daemon}.json (errore o timeout ignorato)"
                record_result "mds_blocked_ops_${mds_daemon}.json" "warn"
            fi
        done
    done

    # Kubernetes MDS/MON pod status e nodi: SOLO se l'ambiente Ceph rilevato
    # e' davvero Rook (CEPH_CMD instradato via kubectl + rook-ceph-tools).
    # Su cephadm/bare-metal con kubectl configurato per un cluster diverso,
    # raccogliere qui pod/nodi sbagliati genererebbe falsi OOM/Pending e
    # sopprimerebbe CEPHADM_STRY_DAEMON in health.py.
    if [[ "${MODE}" == "online" && "${CEPH_CMD[0]:-}" == "kubectl" ]] && \
       run_timeout "$CMD_TIMEOUT" kubectl get deploy -n "$ROOK_NAMESPACE" rook-ceph-tools >/dev/null 2>&1; then
        echo ""
        echo "[ Kubernetes MDS Pod Status ]"
        if run_timeout "$CMD_TIMEOUT" kubectl get pods -n "$ROOK_NAMESPACE" -l app=rook-ceph-mds -o json \
            > "$OUT_DIR/mds_pods_k8s.json" 2>/dev/null; then
            echo "OK  mds_pods_k8s.json"
            record_result "mds_pods_k8s.json" "ok"
        else
            echo "WARN mds_pods_k8s.json (errore o timeout, o cluster non-rook)"
            record_result "mds_pods_k8s.json" "warn"
        fi

        echo ""
        echo "[ Kubernetes MON Pod Status / Node Scheduling ]"
        if run_timeout "$CMD_TIMEOUT" kubectl get pods -n "$ROOK_NAMESPACE" -l app=rook-ceph-mon -o json \
            > "$OUT_DIR/mon_pods_k8s.json" 2>/dev/null; then
            echo "OK  mon_pods_k8s.json"
            record_result "mon_pods_k8s.json" "ok"
        else
            echo "WARN mon_pods_k8s.json (errore o timeout, o cluster non-rook)"
            record_result "mon_pods_k8s.json" "warn"
        fi

        if run_timeout "$CMD_TIMEOUT" kubectl get nodes -o json > "$OUT_DIR/nodes_k8s.json" 2>/dev/null; then
            echo "OK  nodes_k8s.json"
            record_result "nodes_k8s.json" "ok"
        else
            echo "WARN nodes_k8s.json (errore o timeout ignorato)"
            record_result "nodes_k8s.json" "warn"
        fi
    elif command -v kubectl >/dev/null 2>&1; then
        echo "INFO: salto raccolta pod/nodi Kubernetes: ambiente Ceph non Rook "
        echo "      o rook-ceph-tools non verificato (${CEPH_CMD[0]:-})"
    fi
}

if [[ "$MODE" == "online" ]]; then

    echo "+------------------------------------------------+"
    echo "|  CEPH DATA COLLECTION v8.9                      |"
    echo "+------------------------------------------------+"
    echo "Timestamp:       $TIMESTAMP"
    echo "Output:          $OUT_DIR"
    echo "Comando Ceph:    $CMD_STR"
    echo "Retention:       $KEEP_DAYS giorni"
    echo "Sample interval: ${SAMPLE_INTERVAL}s (0 = disattivato)"
    echo "Destinazione:    ${SCP_DEST:-(nessuna: archivio solo locale)}"
    echo "=================================================="

    for entry in "${COLLECT_CMDS[@]}"; do
        if [[ "$entry" == \#* ]]; then
            echo ""; echo "[ ${entry#\#} ]"
            continue
        fi
        outfile="${entry%%|*}"
        args="${entry#*|}"
        # shellcheck disable=SC2086
        run_cmd "$outfile" $args
    done

    echo ""
    echo "[ Recovery Progress ]"
    run_special "progress.json" progress json

    collect_pool_settings
    collect_perf_sample

    # Distinguere il fallimento del comando Ceph dall'assenza di slow ops:
    # il vecchio `|| echo` scriveva "No slow ops detected" anche quando
    # 'ceph health detail' non era riuscito.
    if health_detail_json=$(run_timeout "$CMD_TIMEOUT" "${CEPH_CMD[@]}" health detail -f json 2>/dev/null); then
        if printf '%s\n' "$health_detail_json" | \
            grep -i "slow\|request" > "$OUT_DIR/slow_ops_summary.txt"; then
            echo "OK  slow_ops_summary.txt"
            record_result "slow_ops_summary.txt" "ok"
        else
            echo "No slow ops detected" > "$OUT_DIR/slow_ops_summary.txt"
            echo "OK  slow_ops_summary.txt"
            record_result "slow_ops_summary.txt" "ok"
        fi
    else
        echo "Comando ceph health detail non riuscito (timeout ${CMD_TIMEOUT}s)" > "$OUT_DIR/slow_ops_summary.txt"
        echo "WARN slow_ops_summary.txt (ceph health detail fallito)"
        record_result "slow_ops_summary.txt" "warn"
    fi

    collect_mds_per_fs_data

    sanitize_auth_file
    write_manifest

    echo "=================================================="
    echo "Raccolta completata: $OUT_DIR"

    refresh_latest_link "$TIMESTAMP"
    echo "Link simbolico aggiornato: $LATEST_LINK -> history/$TIMESTAMP"

    cleanup_history
    package_and_send "$OUT_DIR"

    echo "=================================================="
    echo "Done"

else
    echo ""
    echo "+------------------------------------------------+"
    echo "|  MODALITA MANUALE - COPIA E INCOLLA             |"
    echo "+------------------------------------------------+"
    echo "Esegui questi comandi sul cluster Ceph"
    echo "Poi copia i file in: $OUT_DIR"
    echo "=================================================="

    for entry in "${COLLECT_CMDS[@]}"; do
        if [[ "$entry" == \#* ]]; then
            echo ""; echo "# --- ${entry#\#} ---"
            continue
        fi
        outfile="${entry%%|*}"
        args="${entry#*|}"
        echo "ceph $args -f json > $OUT_DIR/$outfile"
    done

    echo ""
    echo "# --- Comandi speciali (no -f json) ---"
    echo "ceph progress json > $OUT_DIR/progress.json"
    echo "ceph health detail -f json | grep -i 'slow\\|request' > $OUT_DIR/slow_ops_summary.txt"
    echo ""
    echo "# --- Impostazioni per pool (ripetere per ogni pool da 'osd pool ls detail') ---"
    echo "ceph osd pool get <POOL> all -f json > $OUT_DIR/pool_settings_<POOL>.json"
    echo ""
    echo "# --- Opzionale: secondo campione di latenza dopo N secondi ---"
    echo "sleep <SAMPLE_INTERVAL>; ceph osd perf -f json > $OUT_DIR/osd_perf_sample2.json"

    echo ""
    echo "# --- Comandi per-filesystem (ripetere per ogni FS da 'ceph fs ls') ---"
    echo "ceph tell mds.<FS>:0 damage ls -f json > $OUT_DIR/damage_<FS>.json"
    echo "ceph fs subvolumegroup ls <FS> -f json > $OUT_DIR/subvolgroup_<FS>.json"
    echo ""
    echo "# --- Comandi per-daemon MDS (ripetere per ogni daemon da 'ceph fs status <FS>') ---"
    echo "ceph tell mds.<DAEMON> perf dump -f json > $OUT_DIR/mds_perf_dump_<DAEMON>.json"
    echo "ceph tell mds.<DAEMON> cache status -f json > $OUT_DIR/mds_cache_status_<DAEMON>.json"
    echo "ceph tell mds.<DAEMON_ATTIVO> session ls -f json > $OUT_DIR/mds_session_ls_<DAEMON_ATTIVO>.json"
    echo "ceph tell mds.<DAEMON_ATTIVO> dump_blocked_ops -f json > $OUT_DIR/mds_blocked_ops_<DAEMON_ATTIVO>.json"
    echo ""
    echo "# --- (opzionale, se rook-ceph su k8s) ---"
    echo "kubectl get pods -n $ROOK_NAMESPACE -l app=rook-ceph-mds -o json > $OUT_DIR/mds_pods_k8s.json"
    echo "kubectl get pods -n $ROOK_NAMESPACE -l app=rook-ceph-mon -o json > $OUT_DIR/mon_pods_k8s.json"
    echo "kubectl get nodes -o json > $OUT_DIR/nodes_k8s.json"

    echo ""
    echo "=================================================="
    echo "Dopo aver copiato i file, esegui il packaging con:"
    echo "  tar -czf $HISTORY_DIR/ceph_snapshot_${TIMESTAMP}.tar.gz -C $HISTORY_DIR $TIMESTAMP"
    echo "  scp -P ${SCP_PORT} -i ${SCP_KEY} $HISTORY_DIR/ceph_snapshot_${TIMESTAMP}.tar.gz ${SCP_TARGET}"
    echo "  rm -rf $LATEST_LINK 2>/dev/null; ln -s $HISTORY_DIR/$TIMESTAMP $LATEST_LINK"
fi
