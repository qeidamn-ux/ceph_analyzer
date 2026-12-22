# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/),
and this project adheres to [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Verifica su cluster Squid 19.2.3 reale, 2026-12-22

Scores change: they are not comparable with those of earlier versions.

#### Security

- `collect.sh`: secrets are removed from every file, not only `auth.json`.
  Passwords in `config_dump.json` (such as `rgw_keystone_admin_password` or
  `mgr/dashboard/RGW_API_SECRET_KEY`) and in the audit log were archived and sent
  in clear text. **Delete existing archives and rotate the keys they contain.**
- `Dockerfile`: runs as an unprivileged user; `collect.sh` left out (the image
  has none of the commands it needs).

#### Fixed

- Field names that Ceph does not produce. Rules R4, R7, R8, R9, R10, R14, R17 and
  R19 could never match; recovery per pool, misplaced objects, `nodeep-scrub`,
  blocking OSDs, disabled MGR modules, CephFS standby and disk models were never
  read. The parsers are now shared, in `modules/_common.py`.
- MDS trim: a healthy MDS was reported as stalled (score 50 with `HEALTH_OK`). The
  criterion is now the one of `MDS_TRIM`.
- OSD latency: commit and apply were added up, doubling the value. Limits now
  depend on the device class.
- Crashes already archived, muted checks and `Health check failed` log lines no
  longer add risk.
- R18 linked a stopped daemon to any error containing part of its name.
- `crush.py`: device class read from the `take` step; `pdu` is a valid type.
- `SOLO_SE_LEADER=1` always skipped the collection on Rook and wherever the MON
  name differs from the host name.
- `mds_cache_trend.py`: works outside Kubernetes (process uptime); a cache that
  is far from its limit is not a problem.
- `mgr.py`: no `ceph orch` advice on Rook. `pg.py`: `list-inconsistent-obj` before
  `pg repair`.
- `config.py`: `rgw_frontends`, `mds_join_fs` and autotuned `osd_memory_target`
  written by cephadm are not overrides.
- `orchestrator.py`, `facts.py`: a hung MGR is reported as unavailable.

#### Added

- `collect.sh`: reduced collection without MON quorum, also when it is lost
  half-way; commands that need the MGR are skipped when it is missing or hung;
  `MAX_RUNTIME`; Kubernetes mount and provisioning events; MDS process status.
- `crush.py`: pools whose failure domain is `osd`, or with fewer domains than
  copies. `mon.py`: single MON and quorum without margin.
- `version.py`: mixed minor releases, end of support, releases up to Umbrella.
- `score_areas` in the JSON output, risk per area in the text report.
- Tests on ten anonymised snapshots of a real lab cluster (`tests/fixtures/`).

#### Changed

- Score computed by area: one fault seen by several modules counts once.
- `health.py`: a weight for each common check instead of 50 for every warning.
- The text report lists the modules with the highest risk first.
- `confidence` is documented as a fixed weight, not a probability.

#### Removed

- `mds_dump.json` (the command no longer exists) and `ec_profiles.json` (unused).

### Verifica 2026-12-17

#### Fixed

- `collect.sh`: `run_timeout` was defined after `detect_ceph()`, so the
  kubectl/rook, podman and docker detection paths always failed with
  "command not found". Every detection path is now validated with
  `ceph fsid` before it is accepted (a `ceph` binary without admin keyring
  no longer produces an empty snapshot that becomes `latest_run`).
- `collect.sh`: `SCP_DEST` can be overridden from the environment;
  `SCP_DEST=""` keeps the archive local.
- `pg.py`: inactive PGs (down, incomplete, stale, unknown, peered) are now
  critical; remapped/backfill PGs are no longer reported as "active+clean".
- `crush.py`: OSD-to-host mapping now uses the `children` of host buckets
  (real `osd tree` JSON has no host field on OSDs); CRUSH weight per host.
- `_common.device_classes`: reads `device_class` (real JSON key).
- `capacity.py` / `facts.py`: pool occupancy uses Ceph's `percent_used`
  (bytes_used is raw, max_avail is net: the old ratio overstated usage).
- `clock.py` / `facts.py`: parse the real `time_skew_status` format.
- `orchestrator.py` / `facts.py`: `orch ps` status is an integer plus
  `status_desc`; offline hosts from `orch host ls` are reported.
- `config.py`: keys written by cephadm bootstrap/orchestrator are not
  counted as overrides.
- `facts.py`: files collected successfully but empty (`[]`) count as
  available data (manifest `commands`).
- `analyze.py`: default paths are relative to the script directory.
- `pyproject.toml`: `analyze`/`history_analyze` included as py-modules
  (installed console scripts failed with "No module named 'analyze'").

#### Added

- `collect.sh`: optional `collect.conf` (git-ignored, `collect.conf.example`)
  for site values; `SOLO_SE_LEADER=1` collects only on the MON quorum leader,
  so the same cron can run on every cephadm `_admin` host; `collect.log`
  rotation (`LOG_MAX_BYTES`); no empty snapshot directory when detection fails.
- `config_attesi.txt` (git-ignored, `config_attesi.txt.example`): config keys
  set on purpose by the site are not counted as overrides.
- Correlation status `not_applicable`: Rook-only rules (R8, R9, R11) on a
  non-Rook cluster and CephFS rules (R12-R15) without CephFS are no longer
  reported as "insufficient data".

#### Changed

- `health.py`: each check has its own weight. `OSDMAP_FLAGS` with only
  maintenance flags (noout, norebalance, nobackfill, norecover, noscrub,
  nodeep-scrub) weighs 10; host checks for hosts without OSD or MON weigh 15.
- `orchestrator.py`: an offline host without OSD or MON weighs 5 (20 with
  data); daemons on an offline host are not counted a second time.
- No SCP destination or user hard-coded in `collect.sh` / docs.
- `ceph_log_analysis.py` / `facts.py` (prova sul lab 17/12): only recent log
  events count (24 h before the snapshot, `stamp` of `ceph log last`) and
  events before the last "Cluster is now healthy" are reported as resolved.
  A healthy cluster scored 80 because of OSDs down 45 hours earlier.
- `collect.sh`: output that is not valid JSON is discarded (`invalid_json` in
  the manifest) instead of producing "JSON malformato" warnings
  (`mds dump` on Squid); `timestamp_utc` converted from local time.
- `csi_cephfs.py`: not applicable without CephFS and CSI users.
- README/docs: module and file counts corrected, placeholder URLs removed;
  duplicate pytest config and unused `setuptools-scm` removed.

## [8.9.0] - 2026-12-17

### Added

- **Phase 1 modules**: capacity, crush, hardware, recovery, clock,
  orchestrator, ceph_log_analysis, cephfs_state — consume files already
  collected but previously unused.
- **Phase 2 modules**: cluster_state, pool_settings — require new
  collector commands (osd df tree, osd stat, quorum_status, mgr stat,
  per-pool settings).
- **Phase 2 collector enhancements**:
  - New P0 commands: `osd df tree`, `osd stat`, `quorum_status`,
    `mgr stat`, per-pool `osd pool get <pool> all`.
  - `manifest.json` now includes `timestamp_utc`, `health_prev`,
    `health_now`, and `sample_interval_seconds`.
  - Optional `SAMPLE_INTERVAL` for a second `osd perf` sample to
    distinguish transient spikes from progressive degradation.
- **Phase 3 correlation engine**: 20 fact-based diagnosis rules (R1-R20)
  in `core/correlator.py`, operating on normalized facts from
  `core/facts.py`. Rules never modify module risks or execute commands.
- **Scoring correction** (October 2026): primary risk at 100% weight,
  secondary risks at 25% each. Prevents false score collapse when
  multiple modules report moderate issues.
- **MDS cache trend**: excludes data points before MDS restarts using
  `startedAt` from `mds_pods_k8s.json` (August 2026 correction).
- **Collector hardening**: configurable `CMD_TIMEOUT` and `SCP_TIMEOUT`,
  `flock`-based mutual exclusion, `auth.json` secret redaction,
  `manifest.json` with per-file sha256 checksums, `.sha256` sidecar
  for the archive.
- **Rook detection**: `detect_ceph()` supports kubectl + rook-ceph-tools
  as transport. False-positive filtering for `CEPHADM_STRAY_DAEMON` on
  Rook-managed clusters.
- **Incident tracking**: `history_analyze.py --incident` tracks MDS trim
  backlog, deadlock age, and MON scheduling across snapshots with
  automatic delta calculation and trend interpretation.
- **Historical analysis**: `history_analyze.py` with snapshot comparison
  tables, OSD utilization reports, and CSV export.
- Project packaging: `pyproject.toml`, `README.md`, `LICENSE`,
  `.gitignore`, `Dockerfile`, CI workflow, documentation.

### Changed

- Collector list (`COLLECT_CMDS`) is now a single shared source for
  both online and manual modes.
- `pg.py` handles both Reef and Squid PG stat formats (`pg_summary`
  nesting, `name` vs `state_name` keys).

### Fixed

- `history_analyze.py`: OSD IN/OUT status now reads from `osd_dump.json`
  (`in` field) instead of relying on `crush_weight` from `osd_df.json`,
  which does not change when an OSD is marked out.

## [8.6.0] - 2026-06-01

Initial internal release with core modules (health, osd, pg, mon, mgr,
pool, version, config, balancer, crash, rados, perf, cephfs, mds,
csi_cephfs, mds_damage, mds_replay_lag, mds_pods, mds_cache_trend,
mds_session_anomaly, mds_lock_deadlock, mon_scheduling,
bluestore_slow_ops) and the base collector.
