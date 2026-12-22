# Data Collector Guide

The `collect.sh` script collects JSON snapshots from a live Ceph cluster
for offline analysis.

---

## Prerequisites

- **Bash 4+** with `set -euo pipefail`
- **Python 3.9+** (used for JSON processing and secret redaction)
- Access to the Ceph CLI via one of:
  - `ceph` binary (bare metal)
  - `cephadm` (containerized)
  - `kubectl` with rook-ceph-tools deployment (Rook on Kubernetes)
  - `podman` or `docker` with a running Ceph container
- (Optional) `flock` for mutual exclusion between concurrent runs
- (Optional) `timeout` for command timeout enforcement
- (Optional) `scp` for remote transfer of snapshots

---

## Usage

### Automated mode (default)

```bash
./collect.sh
```

Runs all commands, writes JSON to a hidden staging directory under
`data/history/`, validates each JSON output, removes empty/invalid files,
writes the manifest, and atomically publishes the snapshot as
`data/history/<YYYYMMDD_HHMMSS>/`. It then updates the `data/latest_run`
symlink, packages as tar.gz with an atomic `.sha256` sidecar, and transfers
via SCP. A failed or interrupted run cleans up the staging directory
without exposing a partial snapshot. The archive is created only after secrets
have been removed from all files.

Schedule with cron:
```
0 7 * * * /path/to/collect.sh
```

### Manual mode

```bash
./collect.sh --manual
```

Prints all commands to stdout for copy-paste execution on the cluster.
Does not execute anything. Files collected this way are **not** redacted: do not
share them as they are.

---

## Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `CMD_TIMEOUT` | `30` | Timeout in seconds for each Ceph/kubectl command |
| `MAX_RUNTIME` | `1200` | Maximum duration in seconds. Past it the remaining commands are skipped and the partial snapshot is still published. 0 = no limit |
| `SCP_TIMEOUT` | `120` | Timeout in seconds for SCP transfer |
| `SAMPLE_INTERVAL` | `0` | Seconds between first and second `osd perf` sample. 0 disables the second sample |
| `SCP_DEST` | *(empty)* | `host:/path` or `user@host:/path`; empty = archive kept locally only |
| `SCP_USER` | *(empty)* | SSH user for SCP transfer (empty = current user) |
| `SCP_KEY` | `~/.ssh/id_ed25519` | SSH key for SCP transfer |
| `SCP_PORT` | `22` | SSH port for SCP transfer |
| `ROOK_NAMESPACE` | `rook-ceph` | Kubernetes namespace for Rook |
| `SOLO_SE_LEADER` | `0` | `1` = collect only on the host running the MON quorum leader |
| `LOG_MAX_BYTES` | `5242880` | Rotate `collect.log` to `collect.log.1` above this size |
| `COLLECT_CONF` | `./collect.conf` | Local config file sourced at startup |

Site values (SCP destination, leader mode) go in `collect.conf` next to
`collect.sh` (git-ignored, see `collect.conf.example`). Use the form
`VAR="${VAR-value}"` so a variable exported by cron or the shell wins.

---

## cephadm clusters with several `_admin` hosts

The collector needs the `client.admin` keyring. On cephadm the hosts with
the `_admin` label receive `/etc/ceph/ceph.conf` and the admin keyring
automatically (`ceph orch host label add <host> _admin`, plus the
`ceph-common` package for the `ceph` CLI).

To keep collecting when one host is down, install the same cron entry on
every `_admin` host (e.g. the three MON hosts) with `SOLO_SE_LEADER=1`:

```
0 7 * * * SOLO_SE_LEADER=1 /opt/ceph_analyzer/collect.sh
```

Only the host running the MON quorum leader collects; the others log
`SKIP` and exit 0. The host comes from `ceph mon metadata`, or on Rook from the
node of the MON pod, so MON names (`a`, `b`, `c`) need not match host names.
Without quorum there is no leader and every host with a readable MON socket
collects. If that host is down, the new leader collects. Each host
keeps its own `data/history`, so send archives to a common `SCP_DEST`
(or run `history_analyze.py` on the destination).

---

## When the Cluster Does Not Answer

**No MON quorum.** Commands to the cluster would hang, so the collector reads
`mon_status` from the MON admin sockets it can reach: `/var/run/ceph` on the
host, `cephadm enter` on cephadm hosts without the `ceph` command, or the MON
pods on Rook. The snapshot holds `mon_status_<name>.json` (plus pods, nodes and
events on Rook), the manifest says `no_quorum: true` and the other commands are
`skipped_no_quorum`. The same happens if the quorum is lost during a collection.
Run it as root on a MON host. If the MON says that a quorum exists, the problem
is access (`client.admin`), and the collector stops with that message.

**No MGR, or a hung one.** Statistics, orchestrator and crash commands are
answered by the MGR. If `ceph mgr stat` reports none, or two of those commands
time out in a row, the rest are recorded as `skipped_no_mgr`.

---

## What Gets Collected

### Core Status (always)

| File | Ceph Command |
|------|-------------|
| `status.json` | `ceph -s` |
| `health_detail.json` | `ceph health detail` |
| `osd_tree.json` | `ceph osd tree` |
| `osd_dump.json` | `ceph osd dump` |
| `osd_df.json` | `ceph osd df` |
| `osd_stat.json` | `ceph osd stat` |
| `pg_stat.json` | `ceph pg stat` |
| `mon_dump.json` | `ceph mon dump` |
| `quorum_status.json` | `ceph quorum_status` |
| `mgr_dump.json` | `ceph mgr dump` |
| `mgr_stat.json` | `ceph mgr stat` |
| `pool_detail.json` | `ceph osd pool ls detail` |
| `versions.json` | `ceph versions` |
| `config_dump.json` | `ceph config dump` |
| `balancer.json` | `ceph balancer status` |
| `crash.json` | `ceph crash ls-new` (archived crashes are left out) |

### Capacity

| File | Ceph Command |
|------|-------------|
| `df_detail.json` | `ceph df detail` |
| `pool_autoscale.json` | `ceph osd pool autoscale-status` |
| `pool_stats.json` | `ceph osd pool stats` |
| `osd_df_tree.json` | `ceph osd df tree` |
| `pool_settings_<pool>.json` | `ceph osd pool get <pool> all` (one per pool) |

### Performance / PG

| File | Ceph Command |
|------|-------------|
| `pg_dump.json` | `ceph pg dump` |
| `osd_perf.json` | `ceph osd perf` |
| `osd_blocked_ops.json` | `ceph osd blocked-by` |
| `pg_dump_stuck.json` | `ceph pg dump_stuck` |
| `osd_perf_sample2.json` | `ceph osd perf` (second sample, if `SAMPLE_INTERVAL > 0`) |

### CRUSH Map

| File | Ceph Command |
|------|-------------|
| `crush_dump.json` | `ceph osd crush dump` |
| `crush_tree.json` | `ceph osd crush tree` |
| `crush_rule_dump.json` | `ceph osd crush rule dump` |
| `crush_class_ls.json` | `ceph osd crush class ls` |
| `device_class.json` | `ceph osd crush tree --show-shadow` |

### Hardware / Devices

| File | Ceph Command |
|------|-------------|
| `osd_metadata.json` | `ceph osd metadata` |
| `device_ls.json` | `ceph device ls` |

### CephFS / MDS (per filesystem, per daemon)

| File | Command |
|------|---------|
| `fs_status.json` | `ceph fs status` |
| `fs_ls.json` | `ceph fs ls` |
| `mds_stat.json` | `ceph mds stat` |
| `fs_dump.json` | `ceph fs dump` |
| `damage_<fs>.json` | `ceph tell mds.<fs>:0 damage ls` |
| `subvolgroup_<fs>.json` | `ceph fs subvolumegroup ls <fs>` |
| `mds_perf_dump_<daemon>.json` | `ceph tell mds.<daemon> perf dump` |
| `mds_status_<daemon>.json` | `ceph tell mds.<daemon> status` (process uptime) |
| `mds_cache_status_<daemon>.json` | `ceph tell mds.<daemon> cache status` |
| `mds_session_ls_<daemon>.json` | `ceph tell mds.<daemon> session ls` (active only) |
| `mds_blocked_ops_<daemon>.json` | `ceph tell mds.<daemon> dump_blocked_ops` (active only) |

### Kubernetes (Rook only)

| File | Command |
|------|---------|
| `mds_pods_k8s.json` | `kubectl get pods -l app=rook-ceph-mds -o json` |
| `mon_pods_k8s.json` | `kubectl get pods -l app=rook-ceph-mon -o json` |
| `nodes_k8s.json` | `kubectl get nodes -o json` |
| `events_failedmount_k8s.json` | `kubectl get events -A --field-selector reason=FailedMount -o json` |
| `events_provisioning_k8s.json` | `kubectl get events -A --field-selector reason=ProvisioningFailed -o json` |

The account needs `get`/`list` on pods and `pods/exec` in the Rook namespace, and
`list` on nodes and events for the whole cluster. Without the last two only
those files are missing.

### Other

| File | Command |
|------|---------|
| `auth.json` | `ceph auth ls` (keys removed) |
| `mon_status_<name>.json` | `mon_status` from the MON admin socket (only without quorum) |
| `ceph_log.json` | `ceph log last 2000` |
| `progress.json` | `ceph progress json` |
| `orch_ls.json` | `ceph orch ls` (cephadm only) |
| `orch_host_ls.json` | `ceph orch host ls` (cephadm only) |
| `orch_ps.json` | `ceph orch ps` (cephadm only) |
| `nfs_cluster_ls.json` | `ceph nfs cluster ls` |
| `manifest.json` | Generated: command results, checksums, health transition, `no_quorum`, `mgr_responding`, `duration_seconds` |

---

## Security

Before the snapshot is published and packaged, every file is scrubbed:

- values of options, fields and environment variables whose name says password,
  secret, token, credentials, keyring, private key, API key, access key and so on
  (for example `rgw_keystone_admin_password` or
  `mgr/dashboard/RGW_API_SECRET_KEY` in `config_dump.json`);
- Ceph keys (`AQ...==`) wherever they are;
- credentials inside URLs, and `password=...`-like text in logs and events,
  audit log included.

A file that cannot be scrubbed is deleted (`redaction_failed`); if the scrubbing
itself fails, the snapshot is discarded. The option names stay, only the values
go. A secret stored under a name that does not suggest it **is not recognised**:
check a snapshot before sharing it outside your organisation.

Archives created before this version may hold clear-text secrets. Delete them,
at the SCP destination too, and rotate the keys they contain.

The archive checksum (`.sha256` sidecar) is transferred alongside the tar and can
be verified with `sha256sum -c`.

---

## Retention

Snapshots older than 30 days (`KEEP_DAYS` in `collect.sh`) are
automatically deleted, including their tar.gz archives and checksum
files.

---

## Troubleshooting

- **"SKIP: una raccolta e' gia' in corso"**: another `collect.sh` is
  running. Wait for it to finish or remove `.collect.lock`.
- **"ERRORE: Ambiente Ceph non rilevato"**: none of the detection
  methods found a working Ceph CLI. Verify that `ceph`, `cephadm`,
  `kubectl`, `podman`, or `docker` is available and can reach the cluster. If the
  quorum is lost, run the collector as root on a MON host.
- **WARN on a specific file**: the command failed or timed out. The
  analyzer handles missing files gracefully, but the corresponding
  module will have limited data.
