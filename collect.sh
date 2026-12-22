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
#
# CHANGELOG correzioni 2026-12-22 (dettagli in CHANGELOG.md):
#   - segreti rimossi da TUTTI i file, non solo da auth.json;
#   - quorum MON perso: raccolta ridotta dai socket locali invece di uscire;
#   - MGR assente: i comandi che dipendono da lui si saltano, non si aspettano;
#   - crash ls-new al posto di crash ls (esclude i crash archiviati);
#   - SOLO_SE_LEADER funziona anche su Rook e con nomi MON diversi dall'host.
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

# Durata massima della raccolta in secondi: superata, i comandi rimanenti si
# saltano e lo snapshot parziale viene comunque pubblicato. 0 = nessun limite.
MAX_RUNTIME="${MAX_RUNTIME:-1200}"
[[ "$MAX_RUNTIME" =~ ^[0-9]+$ ]] || MAX_RUNTIME=1200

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
FINAL_OUT_DIR="$HISTORY_DIR/$TIMESTAMP"
if [[ "$MODE" == "online" ]]; then
    # Raccolta in una directory nascosta: lo snapshot diventa visibile solo
    # dopo manifest/redazione e con un mv atomico sulla stessa partizione.
    STAGING_DIR="$HISTORY_DIR/.tmp_$TIMESTAMP"
    OUT_DIR="$STAGING_DIR"
else
    STAGING_DIR=""
    OUT_DIR="$FINAL_OUT_DIR"
fi
PUBLISHED=0

cleanup_staging() {
    if [[ "${PUBLISHED:-0}" != "1" && -n "${STAGING_DIR:-}" && -d "$STAGING_DIR" ]]; then
        rm -rf -- "$STAGING_DIR"
    fi
}
if [[ "$MODE" == "online" ]]; then
    trap cleanup_staging EXIT
    trap 'exit 130' INT
    trap 'exit 143' TERM
fi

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
    "crash.json|crash ls-new"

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

# File prodotti da comandi che risponde il MGR, non i MON: senza MGR attivo
# restano appesi fino al timeout.
MGR_FILES=" balancer.json crash.json pool_autoscale.json pool_stats.json osd_df.json
 osd_df_tree.json pg_stat.json pg_dump.json pg_dump_stuck.json osd_perf.json
 osd_perf_sample2.json osd_blocked_ops.json device_ls.json orch_ls.json
 orch_host_ls.json orch_ps.json fs_status.json nfs_cluster_ls.json progress.json "
MGR_AVAILABLE=1
MGR_TIMEOUTS=0
MON_TIMEOUTS=0
# Diventa 1 quando i MON non hanno quorum: vedi collect_without_quorum.
NO_QUORUM=0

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

    # Nessun metodo risponde a 'fsid'. Se un MON gira qui (o in Rook) il suo
    # socket locale risponde anche senza quorum: e' il momento in cui i dati
    # servono di piu', non quello in cui uscire a mani vuote.
    if find_mon_sockets; then
        NO_QUORUM=1
        return 0
    fi

    echo "ERRORE: Ambiente Ceph non rilevato o senza accesso admin ('ceph fsid' fallito con ogni metodo)."
    echo "  Su cephadm eseguire collect.sh su un host con label _admin (keyring client.admin in /etc/ceph)."
    echo "  Metodi provati: ceph binario, cephadm, kubectl+rook-ceph-tools (ns=$ROOK_NAMESPACE), podman, docker"
    echo "  Nessun socket MON leggibile su questo host: se il quorum e' perso, eseguire da root su un host MON."
    exit 1
}

# Elenco "nome|tipo|riferimento" dei MON raggiungibili senza passare dal quorum.
MON_SOCKETS=()

mon_status_from() {
    # Stampa il mon_status JSON di una voce di MON_SOCKETS.
    local kind="$1" ref="$2"
    case "$kind" in
        socket) run_timeout "$CMD_TIMEOUT" ceph --admin-daemon "$ref" mon_status ;;
        cephadm) run_timeout "$CMD_TIMEOUT" cephadm enter --name "$ref" -- ceph daemon "$ref" mon_status ;;
        # /run/ceph del pod e' una cartella dell'host: puo' contenere socket di
        # MON che non girano piu', quindi si cerca quello del MON richiesto.
        pod) run_timeout "$CMD_TIMEOUT" kubectl exec -n "$ROOK_NAMESPACE" "${ref#*/}" -c mon -- \
            ceph --admin-daemon "/run/ceph/ceph-mon.${ref%%/*}.asok" mon_status ;;
    esac
}

probe_mon_sockets() {
    # Aggiunge a MON_SOCKETS le voci che rispondono senza quorum. Ritorna 2 se
    # un MON dichiara che il quorum c'e'.
    local entry name kind ref in_quorum
    for entry in "$@"; do
        IFS='|' read -r name kind ref <<< "$entry"
        in_quorum=$(mon_status_from "$kind" "$ref" 2>/dev/null | python3 -c \
          "import json,sys
try:
    print(len(json.load(sys.stdin)['quorum']))
except Exception:
    pass" 2>/dev/null || true)
        [[ -n "$in_quorum" ]] || continue
        if ((in_quorum > 0)); then
            # Il quorum c'e': se 'ceph fsid' non risponde manca il keyring.
            echo "Il MON $name dichiara un quorum di $in_quorum: il problema e' l'accesso client.admin."
            MON_SOCKETS=()
            return 2
        fi
        MON_SOCKETS+=("$entry")
    done
}

find_mon_sockets() {
    local path name entry pods found=()
    if command -v ceph >/dev/null 2>&1; then
        for path in /var/run/ceph/ceph-mon.*.asok /var/run/ceph/*/ceph-mon.*.asok; do
            [[ -S "$path" ]] || continue
            name="${path##*/ceph-mon.}"
            found+=("${name%.asok}|socket|$path")
        done
    elif command -v cephadm >/dev/null 2>&1; then
        for path in /var/run/ceph/*/ceph-mon.*.asok; do
            [[ -S "$path" ]] || continue
            name="${path##*/ceph-mon.}"
            name="${name%.asok}"
            found+=("$name|cephadm|mon.$name")
        done
    fi
    if ((${#found[@]})); then
        probe_mon_sockets "${found[@]}" || return 1
    fi
    # I socket locali possono essere resti di MON non piu' in esecuzione: se
    # nessuno risponde si prova comunque Rook.
    if ((${#MON_SOCKETS[@]} == 0)) && command -v kubectl >/dev/null 2>&1; then
        found=()
        pods=$(run_timeout "$CMD_TIMEOUT" kubectl get pods -n "$ROOK_NAMESPACE" -l app=rook-ceph-mon \
            --field-selector status.phase=Running \
            -o 'jsonpath={range .items[*]}{.metadata.labels.ceph_daemon_id}/{.metadata.name}{"\n"}{end}' \
            2>/dev/null || true)
        while IFS= read -r entry; do
            [[ "$entry" == ?*/?* ]] && found+=("${entry%%/*}|pod|$entry")
        done <<< "$pods"
        if ((${#found[@]})); then
            probe_mon_sockets "${found[@]}" || return 1
        fi
    fi
    ((${#MON_SOCKETS[@]})) || return 1
    # Serve solo a far riconoscere l'ambiente ad analyze.py e ai passi successivi.
    if [[ "${MON_SOCKETS[0]}" == *"|pod|"* ]]; then
        CEPH_CMD=("kubectl" "exec" "-n" "$ROOK_NAMESPACE" "deploy/rook-ceph-tools" "--" "ceph")
    else
        CEPH_CMD=("ceph")
    fi
}

leader_check() {
    # Esce (0) se questo host non ospita il leader del quorum MON.
    [[ "$SOLO_SE_LEADER" == "1" ]] || return 0
    local leader me leader_host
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
    # Il nome del MON coincide con l'host solo su cephadm. Su Rook i MON si
    # chiamano a, b, c: confrontarli con l'host saltava la raccolta ovunque.
    leader_host="$leader"
    if [[ "$leader" != "$me" ]]; then
        if [[ "${CEPH_CMD[0]}" == "kubectl" ]]; then
            leader_host=$(run_timeout "$CMD_TIMEOUT" kubectl get pods -n "$ROOK_NAMESPACE" \
                -l "app=rook-ceph-mon,ceph_daemon_id=$leader" \
                -o 'jsonpath={.items[0].spec.nodeName}' 2>/dev/null || true)
            if [[ -z "$leader_host" ]]; then
                echo "WARN: nodo del MON leader '$leader' non leggibile, raccolta eseguita comunque su $me"
                return 0
            fi
        else
            leader_host=$(run_timeout "$CMD_TIMEOUT" "${CEPH_CMD[@]}" mon metadata "$leader" -f json 2>/dev/null | \
                python3 -c "import json,sys
try:
    print(json.load(sys.stdin).get('hostname', ''))
except Exception:
    pass" 2>/dev/null || true)
            leader_host="${leader_host:-$leader}"
        fi
    fi
    if [[ "${leader_host%%.*}" != "$me" ]]; then
        echo "SKIP: SOLO_SE_LEADER=1 e il leader del quorum e' $leader su $leader_host (questo host: $me)"
        exit 0
    fi
    echo "Leader del quorum: $me (SOLO_SE_LEADER=1)"
}

check_mgr() {
    # 'mgr stat' lo risponde il MON: dice se il MGR c'e' senza aspettarlo.
    local available
    available=$(run_timeout "$CMD_TIMEOUT" "${CEPH_CMD[@]}" mgr stat -f json 2>/dev/null | python3 -c \
      "import json,sys
try:
    print(json.load(sys.stdin).get('available', ''))
except Exception:
    pass" 2>/dev/null || true)
    if [[ "$available" == "False" ]]; then
        MGR_AVAILABLE=0
        echo "WARN: nessun MGR attivo, salto i comandi che dipendono da lui"
    fi
}

if [[ "$MODE" == "online" ]]; then
    detect_ceph
    if ((NO_QUORUM == 0)); then
        leader_check
        check_mgr
    fi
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
    # Un file vuoto non e' JSON valido: va scartato come output assente.
    [[ -s "$1" ]] || return 1
    python3 -c 'import json,sys; json.load(open(sys.argv[1]))' "$1" 2>/dev/null
}

deadline_reached() {
    ((MAX_RUNTIME > 0 && SECONDS > MAX_RUNTIME))
}

safe_filename_part() {
    printf '%s' "$1" | tr -c '[:alnum:]._-' '_'
}

publish_json_output() {
    local outfile="$1"
    local tmpfile="$2"
    if [[ ! -s "$tmpfile" ]]; then
        rm -f -- "$tmpfile" "$OUT_DIR/$outfile"
        echo "WARN $outfile (output vuoto, file scartato)"
        record_result "$outfile" "empty"
        return 0
    fi
    if ! valid_json "$tmpfile"; then
        rm -f -- "$tmpfile" "$OUT_DIR/$outfile"
        echo "WARN $outfile (output non JSON, file scartato)"
        record_result "$outfile" "invalid_json"
        return 0
    fi
    mv -f -- "$tmpfile" "$OUT_DIR/$outfile"
    echo "OK  $outfile"
    record_result "$outfile" "ok"
}

run_json_output() {
    # Esegue un comando che deve produrre JSON in un file temporaneo e lo
    # pubblica solo se il comando riesce e l'output e' JSON non vuoto.
    local outfile="$1"
    local warn_detail="$2"
    shift 2
    local tmpfile="$OUT_DIR/.${outfile}.tmp"
    local needs_mgr=0 rc=0
    [[ "$MGR_FILES" == *[[:space:]]"$outfile"[[:space:]]* || "$outfile" == subvolgroup_* ]] && needs_mgr=1
    if deadline_reached; then
        echo "SKIP $outfile (superato MAX_RUNTIME=${MAX_RUNTIME}s)"
        record_result "$outfile" "skipped_deadline"
        return 0
    fi
    if ((NO_QUORUM)) && [[ "$outfile" != mon_status_* && "$outfile" != *_k8s.json ]]; then
        record_result "$outfile" "skipped_no_quorum"
        return 0
    fi
    if ((needs_mgr && MGR_AVAILABLE == 0)); then
        echo "SKIP $outfile (nessun MGR attivo)"
        record_result "$outfile" "skipped_no_mgr"
        return 0
    fi
    rm -f -- "$tmpfile"
    "$@" > "$tmpfile" 2>/dev/null || rc=$?
    if ((needs_mgr)); then
        # 124 = timeout. Un MGR vivo per i MON ma bloccato farebbe scadere
        # ogni comando: dopo due di fila lo si considera assente.
        if ((rc == 124)); then MGR_TIMEOUTS=$((MGR_TIMEOUTS + 1)); else MGR_TIMEOUTS=0; fi
        if ((MGR_TIMEOUTS >= 2)); then
            MGR_AVAILABLE=0
            echo "WARN: il MGR non risponde (2 timeout di fila), salto i comandi che dipendono da lui"
        fi
    fi
    if ((rc == 0)); then
        publish_json_output "$outfile" "$tmpfile"
    else
        # comando fallito: nessun output parziale (nemmeno JSON valido) resta
        rm -f -- "$tmpfile" "$OUT_DIR/$outfile"
        echo "WARN $outfile ($warn_detail)"
        record_result "$outfile" "warn"
    fi
    if [[ "${asks_mon:-0}" == "1" ]] && ((needs_mgr == 0)); then
        if ((rc == 124)); then MON_TIMEOUTS=$((MON_TIMEOUTS + 1)); else MON_TIMEOUTS=0; fi
        ((MON_TIMEOUTS != 2)) || check_quorum_lost
    fi
}

check_quorum_lost() {
    # Due timeout di fila su comandi a cui rispondono i MON: il quorum puo'
    # essersi perso a raccolta iniziata. Lo dice il socket locale; senza
    # socket si continua (rete lenta, host senza MON).
    local saved=("${CEPH_CMD[@]}")
    if find_mon_sockets; then
        NO_QUORUM=1
        echo "WARN: quorum MON perso durante la raccolta, salto i comandi verso il cluster"
        collect_mon_sockets
    fi
    CEPH_CMD=("${saved[@]}")
}

collect_mon_sockets() {
    local entry name kind ref
    for entry in "${MON_SOCKETS[@]}"; do
        IFS='|' read -r name kind ref <<< "$entry"
        run_json_output "mon_status_$(safe_filename_part "$name").json" "socket del MON non leggibile" \
            mon_status_from "$kind" "$ref"
    done
}

run_cmd() {
    # asks_mon e' letta da run_json_output (scope dinamico di bash).
    # shellcheck disable=SC2034
    local outfile="$1" asks_mon=1; shift
    run_json_output "$outfile" "errore o timeout ${CMD_TIMEOUT}s ignorato" \
        run_timeout "$CMD_TIMEOUT" "${CEPH_CMD[@]}" "$@" -f json
}

# Comandi con output json nativo (NON accettano '-f json')
run_special() {
    local outfile="$1"; shift
    run_json_output "$outfile" "errore o timeout ${CMD_TIMEOUT}s ignorato" \
        run_timeout "$CMD_TIMEOUT" "${CEPH_CMD[@]}" "$@"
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

sanitize_snapshot() {
    # Toglie i segreti da ogni file prima che lo snapshot diventi visibile e
    # venga spedito. Prima si puliva solo auth.json, ma 'config dump' riporta
    # in chiaro le password (es. rgw_keystone_admin_password) e il log di
    # audit i comandi che le impostano. Un file non pulibile viene eliminato.
    local failed name
    if ! failed=$(python3 - "$OUT_DIR" <<'PY'
import json
import os
import re
import sys

REDACTED = "<redacted>"
# Parola intera dentro un nome: 'smtp_password' si', 'monkey' no. Nel dubbio si
# toglie: l'analyzer usa i nomi delle opzioni, non questi valori.
NAME = re.compile(
    r"(^|[^a-z0-9])(pass(word|wd|phrase)?|secrets?|tokens?|credentials?|keyring|private_?key|api_?key"
    r"|access_?key|secret_?key|encryption_keys?|unlock_?key|jwt)([^a-z0-9]|$)",
    re.I,
)
CEPH_KEY = re.compile(r"\bAQ[A-Za-z0-9+/]{36}==")
URL_CREDENTIALS = re.compile(r"(\b[a-z][a-z0-9+.-]*://)[^\s/:@\"']+:[^\s/@\"']+@", re.I)
# Nel testo libero: password=xxx, --secret-key xxx, "secret": "xxx".
INLINE = re.compile(
    r"((?:pass(?:word|wd|phrase)|secret(?:[_-]?key)?|token|api[_-]?key|access[_-]?key)"
    r"[\"']?\s*(?:[:=]\s*|\s)[\"']?)([^\s\"',}\]]+)",
    re.I,
)
# Audit log: {"prefix": "config set", "name": "rgw_..._password", "value": "xxx"}
# e {"prefix": "config-key set", "key": "...", "val": "xxx"}.
NAME_VALUE = re.compile(r"(\"(?:name|key)\"\s*:\s*\"([^\"]+)\"[^{}]*?\"val(?:ue)?\"\s*:\s*\")((?:[^\"\\\\]|\\\\.)*)")


def scrub_text(text, free_text):
    text = CEPH_KEY.sub(REDACTED, text)
    text = URL_CREDENTIALS.sub(r"\1" + REDACTED + "@", text)
    if free_text:
        text = NAME_VALUE.sub(lambda m: m.group(1) + (REDACTED if NAME.search(m.group(2)) else m.group(3)), text)
        text = INLINE.sub(r"\1" + REDACTED, text)
    return text


def scrub(value, is_auth=False, free_text=False):
    if isinstance(value, dict):
        # {"name": "rgw_keystone_admin_password", "value": "xxx"}: config dump,
        # variabili d'ambiente dei pod.
        secret_entry = isinstance(value.get("name"), str) and NAME.search(value["name"])
        result = {}
        for key, item in value.items():
            secret = NAME.search(str(key)) or (is_auth and key == "key") or (secret_entry and key == "value")
            if secret and isinstance(item, str) and item:
                result[key] = REDACTED
            else:
                # 'message' (log, eventi, health) e' testo libero; altrove una
                # frase come "token bucket" non va toccata.
                result[key] = scrub(item, is_auth, free_text or key in ("message", "cmd", "args", "command"))
        return result
    if isinstance(value, list):
        return [scrub(item, is_auth, free_text) for item in value]
    if isinstance(value, str):
        return scrub_text(value, free_text)
    return value


def replace(path, text):
    tmp = os.path.join(os.path.dirname(path), "." + os.path.basename(path) + ".redact")
    with open(tmp, "w", encoding="utf-8") as handle:
        handle.write(text)
    os.replace(tmp, path)


directory = sys.argv[1]
for name in sorted(os.listdir(directory)):
    path = os.path.join(directory, name)
    if name.startswith(".") or not os.path.isfile(path):
        continue
    try:
        with open(path, encoding="utf-8") as handle:
            text = handle.read()
        if name.endswith(".json"):
            payload = json.loads(text)
            cleaned = scrub(payload, is_auth=name == "auth.json")
            if cleaned != payload:
                replace(path, json.dumps(cleaned))
        else:
            cleaned = scrub_text(text, True)
            if cleaned != text:
                replace(path, cleaned)
    except (OSError, ValueError, RecursionError):
        os.unlink(path)
        print(name)
PY
    ); then
        # Senza la certezza che i segreti siano stati tolti non si pubblica.
        echo "ERRORE: redazione dei segreti fallita, snapshot scartato"
        exit 1
    fi
    while IFS= read -r name; do
        [[ -n "$name" ]] || continue
        echo "WARN $name (redazione non riuscita, file rimosso)"
        record_result "$name" "redaction_failed"
    done <<< "$failed"
    echo "OK  segreti rimossi da tutti i file"
}

collect_pool_settings() {
    # 'osd pool get <pool> all' e' supportato da Reef/Squid. Un pool con
    # nome contenente caratteri speciali viene salvato con un nome file
    # sanitizzato; il nome reale resta dentro il JSON come 'pool_name'.
    ((NO_QUORUM == 0)) || return 0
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
        safe=$(safe_filename_part "$pool")
        outfile="pool_settings_${safe}.json"
        tmpfile="$OUT_DIR/.${outfile}.tmp"
        local processed_tmp="$OUT_DIR/.${outfile}.proc.tmp"
        rm -f -- "$tmpfile" "$processed_tmp"
        if deadline_reached; then
            echo "SKIP $outfile (superato MAX_RUNTIME=${MAX_RUNTIME}s)"
            record_result "$outfile" "skipped_deadline"
            continue
        fi

        if run_timeout "$CMD_TIMEOUT" "${CEPH_CMD[@]}" osd pool get "$pool" all -f json \
            > "$tmpfile" 2>/dev/null; then
            if [[ ! -s "$tmpfile" ]]; then
                rm -f -- "$tmpfile" "$processed_tmp" "$OUT_DIR/$outfile"
                echo "WARN $outfile (output vuoto, file scartato)"
                record_result "$outfile" "empty"
                continue
            fi
            python3 - "$tmpfile" "$processed_tmp" "$pool" <<'PY'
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
            publish_json_output "$outfile" "$processed_tmp"
            rm -f -- "$tmpfile"
        else
            rm -f -- "$tmpfile" "$processed_tmp" "$OUT_DIR/$outfile"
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
    if ((MGR_AVAILABLE == 0 || NO_QUORUM)) || deadline_reached; then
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
        "$LATEST_LINK/status.json" "$SAMPLE_INTERVAL" "$NO_QUORUM" "$SECONDS" "$MGR_AVAILABLE" <<'PY'
import datetime
import hashlib
import json
import os
import sys

out_dir, timestamp, ceph_cmd, manifest_path, prev_health_file, sample_interval = sys.argv[1:7]
no_quorum, elapsed, mgr_available = sys.argv[7:10]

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
    "no_quorum": no_quorum == "1",
    # None senza quorum: non lo si puo' sapere.
    "mgr_responding": None if no_quorum == "1" else mgr_available == "1",
    "duration_seconds": int(elapsed),
    "commands": commands,
    "files": files,
    "notes": (
        "segreti rimossi da tutti i file; checksum dell'archivio nel file .sha256 sidecar; "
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
    local archive_dir
    archive_dir="$(dirname "$src_dir")"
    local tar_path="$archive_dir/$tar_name"
    local tmp_tar="$archive_dir/.${tar_name}.tmp"

    echo ""
    echo "=================================================="
    echo "[ Packaging ]"
    echo "Creazione archivio: $tar_path"
    rm -f -- "$tmp_tar"
    if ! tar -czf "$tmp_tar" -C "$archive_dir" "$(basename "$src_dir")"; then
        rm -f -- "$tmp_tar"
        echo "ERRORE  Creazione archivio fallita"
        return 1
    fi
    mv -f -- "$tmp_tar" "$tar_path"
    local size
    size=$(du -sh "$tar_path" | cut -f1)
    echo "OK  $tar_name  ($size)"

    # Checksum sidecar in formato compatibile con 'sha256sum -c'.
    local checksum_name="${tar_name}.sha256"
    local checksum_path="$archive_dir/$checksum_name"
    local tmp_checksum="$archive_dir/.${checksum_name}.tmp"
    rm -f -- "$tmp_checksum"
    if ! (cd "$archive_dir" && sha256sum "$tar_name" > "$tmp_checksum"); then
        rm -f -- "$tmp_checksum"
        echo "ERRORE  Creazione checksum fallita"
        return 1
    fi
    mv -f -- "$tmp_checksum" "$checksum_path"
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
mds_daemons() {
    # Nomi dei demoni MDS assegnati al filesystem $1; $2 = all | active.
    [[ -s "$OUT_DIR/fs_dump.json" ]] || return 0
    python3 - "$OUT_DIR/fs_dump.json" "$1" "$2" <<'PY' || true
import json
import sys

try:
    with open(sys.argv[1]) as handle:
        filesystems = json.load(handle).get("filesystems", [])
    for filesystem in filesystems:
        mdsmap = filesystem.get("mdsmap", {})
        if mdsmap.get("fs_name") != sys.argv[2]:
            continue
        for daemon in mdsmap.get("info", {}).values():
            if sys.argv[3] == "all" or daemon.get("state") == "up:active":
                print(daemon["name"])
except (OSError, ValueError, AttributeError, KeyError, TypeError):
    pass
PY
}

collect_mds_per_fs_data() {
    ((NO_QUORUM == 0)) || return 0
    echo ""
    echo "[ MDS Damage / Subvolume Integrity / Replay Lag ]"

    FS_NAMES=$(run_timeout "$CMD_TIMEOUT" "${CEPH_CMD[@]}" fs ls -f json 2>/dev/null | python3 -c \
      "import json,sys
try:
    data=json.load(sys.stdin)
    print('\n'.join(f['name'] for f in data))
except Exception:
    pass" 2>/dev/null || true)

    local fs safe_fs outfile mds_daemon safe_daemon
    while IFS= read -r fs; do
        [[ -n "$fs" ]] || continue
        safe_fs=$(safe_filename_part "$fs")

        outfile="damage_${safe_fs}.json"
        run_json_output "$outfile" "errore o timeout ignorato" \
            run_timeout "$CMD_TIMEOUT" "${CEPH_CMD[@]}" tell "mds.${fs}:0" damage ls -f json

        outfile="subvolgroup_${safe_fs}.json"
        run_json_output "$outfile" "errore o timeout ignorato" \
            run_timeout "$CMD_TIMEOUT" "${CEPH_CMD[@]}" fs subvolumegroup ls "$fs" -f json

        # Demoni dal 'fs dump' (risposto dai MON): 'fs status' richiede il MGR.
        MDS_DAEMONS=$(mds_daemons "$fs" all)

        while IFS= read -r mds_daemon; do
            [[ -n "$mds_daemon" ]] || continue
            safe_daemon=$(safe_filename_part "$mds_daemon")
            outfile="mds_perf_dump_${safe_daemon}.json"
            run_json_output "$outfile" "errore o timeout ignorato" \
                run_timeout "$CMD_TIMEOUT" "${CEPH_CMD[@]}" tell "mds.${mds_daemon}" perf dump -f json

            # uptime del processo: distingue la crescita della cache da un riavvio
            outfile="mds_status_${safe_daemon}.json"
            run_json_output "$outfile" "errore o timeout ignorato" \
                run_timeout "$CMD_TIMEOUT" "${CEPH_CMD[@]}" tell "mds.${mds_daemon}" status -f json

            outfile="mds_cache_status_${safe_daemon}.json"
            run_json_output "$outfile" "errore o timeout ignorato" \
                run_timeout "$CMD_TIMEOUT" "${CEPH_CMD[@]}" tell "mds.${mds_daemon}" cache status -f json
        done <<< "$MDS_DAEMONS"

        # session ls: solo sul/i daemon ATTIVO/I (lo standby-replay non
        # gestisce sessioni client proprie)
        ACTIVE_MDS_DAEMONS=$(mds_daemons "$fs" active)

        while IFS= read -r mds_daemon; do
            [[ -n "$mds_daemon" ]] || continue
            safe_daemon=$(safe_filename_part "$mds_daemon")
            outfile="mds_session_ls_${safe_daemon}.json"
            run_json_output "$outfile" "errore o timeout ignorato" \
                run_timeout "$CMD_TIMEOUT" "${CEPH_CMD[@]}" tell "mds.${mds_daemon}" session ls -f json

            # dump_blocked_ops: rileva richieste bloccate da tempo anomalo
            # (deadlock nella macchina a stati dei lock), non solo il volume
            # di scrittura o il trim del journal — vedi mds_lock_deadlock.py
            outfile="mds_blocked_ops_${safe_daemon}.json"
            run_json_output "$outfile" "errore o timeout ignorato" \
                run_timeout "$CMD_TIMEOUT" "${CEPH_CMD[@]}" tell "mds.${mds_daemon}" dump_blocked_ops -f json
        done <<< "$ACTIVE_MDS_DAEMONS"
    done <<< "$FS_NAMES"

}

collect_k8s_data() {
    # Kubernetes MDS/MON pod status e nodi: SOLO se l'ambiente Ceph rilevato
    # e' davvero Rook (CEPH_CMD instradato via kubectl + rook-ceph-tools).
    # Su cephadm/bare-metal con kubectl configurato per un cluster diverso,
    # raccogliere qui pod/nodi sbagliati genererebbe falsi OOM/Pending e
    # sopprimerebbe CEPHADM_STRAY_DAEMON in health.py.
    if [[ "${CEPH_CMD[0]:-}" == "kubectl" ]]; then
        echo ""
        echo "[ Kubernetes: pod MDS/MON, nodi, eventi ]"
        run_json_output "mds_pods_k8s.json" "errore o timeout, o cluster non-rook" \
            run_timeout "$CMD_TIMEOUT" kubectl get pods -n "$ROOK_NAMESPACE" -l app=rook-ceph-mds -o json
        run_json_output "mon_pods_k8s.json" "errore o timeout, o cluster non-rook" \
            run_timeout "$CMD_TIMEOUT" kubectl get pods -n "$ROOK_NAMESPACE" -l app=rook-ceph-mon -o json
        run_json_output "nodes_k8s.json" "errore o timeout ignorato" \
            run_timeout "$CMD_TIMEOUT" kubectl get nodes -o json
        # I problemi di mount dei volumi CSI sono eventi Kubernetes, in tutti
        # i namespace: nel log di Ceph non compaiono. Serve il permesso di
        # leggere gli eventi del cluster.
        run_json_output "events_failedmount_k8s.json" "errore, timeout o permesso negato" \
            run_timeout "$CMD_TIMEOUT" kubectl get events -A --field-selector reason=FailedMount -o json
        run_json_output "events_provisioning_k8s.json" "errore, timeout o permesso negato" \
            run_timeout "$CMD_TIMEOUT" kubectl get events -A --field-selector reason=ProvisioningFailed -o json
    elif command -v kubectl >/dev/null 2>&1; then
        echo "INFO: salto raccolta pod/nodi Kubernetes: ambiente Ceph non Rook (${CEPH_CMD[0]:-})"
    fi
}

collect_without_quorum() {
    echo ""
    echo "[ QUORUM MON NON DISPONIBILE: raccolta ridotta dai socket locali ]"
    local entry
    collect_mon_sockets
    # I comandi verso il cluster resterebbero appesi: si segnano come saltati.
    for entry in "${COLLECT_CMDS[@]}"; do
        [[ "$entry" == \#* ]] || record_result "${entry%%|*}" "skipped_no_quorum"
    done
}

collect_from_cluster() {
    local entry outfile args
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

    # Dal file gia' raccolto: se manca, il comando e' fallito e non si puo'
    # dichiarare "nessuna slow op".
    local slow_out="$OUT_DIR/slow_ops_summary.txt"
    if [[ -s "$OUT_DIR/health_detail.json" ]]; then
        grep -i "slow\|request" "$OUT_DIR/health_detail.json" > "$slow_out" || \
            printf 'No slow ops detected\n' > "$slow_out"
        echo "OK  slow_ops_summary.txt"
        record_result "slow_ops_summary.txt" "ok"
    else
        printf 'Comando ceph health detail non riuscito (timeout %ss)\n' "$CMD_TIMEOUT" > "$slow_out"
        echo "WARN slow_ops_summary.txt (ceph health detail fallito)"
        record_result "slow_ops_summary.txt" "warn"
    fi

    collect_mds_per_fs_data
}

if [[ "$MODE" == "online" ]]; then

    echo "+------------------------------------------------+"
    echo "|  CEPH DATA COLLECTION v8.9                      |"
    echo "+------------------------------------------------+"
    echo "Timestamp:       $TIMESTAMP"
    echo "Output:          $OUT_DIR"
    echo "Comando Ceph:    $CMD_STR"
    echo "Retention:       $KEEP_DAYS giorni"
    echo "Durata massima:  ${MAX_RUNTIME}s (0 = nessun limite)"
    echo "Sample interval: ${SAMPLE_INTERVAL}s (0 = disattivato)"
    echo "Destinazione:    ${SCP_DEST:-(nessuna: archivio solo locale)}"
    echo "=================================================="

    if ((NO_QUORUM)); then
        collect_without_quorum
    else
        collect_from_cluster
    fi
    collect_k8s_data

    sanitize_snapshot
    write_manifest

    # Pubblicazione atomica dello snapshot: la directory nascosta diventa
    # visibile solo ora, completa di manifest e file redatti.
    if [[ -n "$STAGING_DIR" ]]; then
        mv -T -- "$STAGING_DIR" "$FINAL_OUT_DIR"
        PUBLISHED=1
        OUT_DIR="$FINAL_OUT_DIR"
    fi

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
    echo "ceph tell mds.<DAEMON> status -f json > $OUT_DIR/mds_status_<DAEMON>.json"
    echo "ceph tell mds.<DAEMON> cache status -f json > $OUT_DIR/mds_cache_status_<DAEMON>.json"
    echo "ceph tell mds.<DAEMON_ATTIVO> session ls -f json > $OUT_DIR/mds_session_ls_<DAEMON_ATTIVO>.json"
    echo "ceph tell mds.<DAEMON_ATTIVO> dump_blocked_ops -f json > $OUT_DIR/mds_blocked_ops_<DAEMON_ATTIVO>.json"
    echo ""
    echo "# --- (opzionale, se rook-ceph su k8s) ---"
    echo "kubectl get pods -n $ROOK_NAMESPACE -l app=rook-ceph-mds -o json > $OUT_DIR/mds_pods_k8s.json"
    echo "kubectl get pods -n $ROOK_NAMESPACE -l app=rook-ceph-mon -o json > $OUT_DIR/mon_pods_k8s.json"
    echo "kubectl get nodes -o json > $OUT_DIR/nodes_k8s.json"
    echo "kubectl get events -A --field-selector reason=FailedMount -o json > $OUT_DIR/events_failedmount_k8s.json"
    echo "kubectl get events -A --field-selector reason=ProvisioningFailed -o json > $OUT_DIR/events_provisioning_k8s.json"

    echo ""
    echo "=================================================="
    echo "ATTENZIONE: in modalita' manuale i segreti NON vengono rimossi. Prima di"
    echo "condividere i file togliere le chiavi da auth.json e le password da config_dump.json."
    echo ""
    echo "Dopo aver copiato i file, esegui il packaging con:"
    echo "  tar -czf $HISTORY_DIR/ceph_snapshot_${TIMESTAMP}.tar.gz -C $HISTORY_DIR $TIMESTAMP"
    echo "  scp -P ${SCP_PORT} -i ${SCP_KEY} $HISTORY_DIR/ceph_snapshot_${TIMESTAMP}.tar.gz ${SCP_TARGET}"
    echo "  rm -rf $LATEST_LINK 2>/dev/null; ln -s $HISTORY_DIR/$TIMESTAMP $LATEST_LINK"
fi
