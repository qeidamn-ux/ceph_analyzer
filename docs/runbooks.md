# Correlation Runbooks

Each correlation rule in `core/correlator.py` references a runbook ID
(`RB-01` ... `RB-20`). These runbooks describe the initial manual checks
suggested by the rule. They are read-only guidance: the analyzer never
executes these commands automatically.

---

## RB-01 — R1: Single OSD disk in degradation

**Typical evidence:** one slow OSD with `BLUESTORE_SLOW_OP_ALERT` and an
isolated latency outlier versus peer OSDs.

**Checks:**
- Verify SMART/device information for the OSD device (`smartctl -a`).
- Inspect BlueStore allocator fragmentation on that OSD.
- Review recent OSD logs for media or controller errors.
- Do not replace all disks when the anomaly is isolated to one OSD.

---

## RB-02 — R2: Shared bottleneck (host/network/controller)

**Typical evidence:** multiple slow OSDs sharing the same known host and
device class.

**Checks:**
- Verify network links, controllers and host load before replacing disks.
- Check whether other OSDs on the same host show correlated latency.
- Review host NIC/controller errors and saturation.

---

## RB-03 — R3: Transient or already resolved slow op

**Typical evidence:** `BLUESTORE_SLOW_OP_ALERT` is active but no OSD is
currently above threshold, or outliers are improving in the second sample.

**Checks:**
- Monitor with closely spaced `ceph osd perf` samples.
- Compare event timestamps with the alert history.
- Avoid immediate repair actions while latency is normal.

---

## RB-04 — R4: Recovery blocked by lack of space

**Typical evidence:** blocked recovery, stuck PGs and nearfull OSDs with no
active progress.

**Checks:**
- Free space or add capacity before repair/reweight operations.
- Identify nearfull OSDs and pools with high utilization.
- Verify whether backfill/recovery is stalled by capacity limits.

---

## RB-05 — R5: Inconsistent PGs on a reduced-redundancy pool

**Typical evidence:** inconsistent PGs in a pool with low `size`/`min_size`.

**Checks:**
- Inspect the acting OSDs before running `pg repair`.
- Confirm pool redundancy and CRUSH placement.
- Investigate disk or network errors affecting the relevant OSDs.

---

## RB-06 — R6: Degraded PGs without recovery capacity

**Typical evidence:** degraded PGs, OSDs marked out and no active recovery.

**Checks:**
- Restore OSDs or weights, or add capacity so recovery can proceed.
- Check whether recovery is blocked by nearfull conditions.
- Review CRUSH topology for availability constraints.

---

## RB-07 — R7: Time cause (clock skew) instead of storage

**Typical evidence:** high monitor clock offsets, quorum not stable or
quorum data inconsistent between `mon_dump` and `quorum_status`.

**Checks:**
- Verify NTP/chrony synchronization on monitor hosts.
- Check MON logs and quorum status before investigating storage.
- Recheck clock offsets after time synchronization stabilizes.

---

## RB-08 — R8: Quorum lost for MON process/store

**Typical evidence:** insufficient quorum members and MON pods Pending
without a node assignment.

**Checks:**
- Inspect logs and stores of MONs outside quorum.
- Verify MON pod scheduling and persistent volume availability.
- Restore enough MON members to regain majority.

---

## RB-09 — R9: Quorum lost for Kubernetes node NotReady

**Typical evidence:** insufficient quorum members and Kubernetes nodes in
NotReady state.

**Checks:**
- Repair or drain the affected Kubernetes node.
- Verify MON pods and node readiness before intervening on MON data.
- Restore quorum majority.

---

## RB-10 — R10: MGR unavailable with dependent modules inactive

**Typical evidence:** MGR unavailable and dependent modules disabled.

**Checks:**
- Verify the active/standby MGR daemons and their logs.
- Restore MGR availability first.
- Do not investigate dependent modules until MGR is back.

---

## RB-11 — R11: `CEPHADM_STRAY_HOST` false positive on Rook

**Typical evidence:** the check is present on a Rook-managed cluster.

**Checks:**
- Ignore the check for Rook risk scoring.
- Verify the environment only if a cephadm host is expected.
- Confirm orchestration detection from the manifest.

---

## RB-12 — R12: MDS cache growing with trim stalled

**Typical evidence:** cache items growing over multiple collections while
journal trim is stalled.

**Checks:**
- Collect evidence from MDS perf/cache dumps and `mds_log` counters.
- Verify the daemon role (active vs standby-replay) before any restart.
- Plan a restart only after confirming the role and impact.

---

## RB-13 — R13: Live client holds an MDS lock

**Typical evidence:** old blocked request IDs and active session IDs.

**Checks:**
- Identify the client/entity behind the blocked request.
- Check mount status and client health.
- Do not perform blind session eviction.

---

## RB-14 — R14: Incorrect CSI CephFS credentials

**Typical evidence:** CSI client capabilities missing, pending PVCs or
mount failures, while client sessions are not collected.

**Checks:**
- Verify the CSI keyring and `mds` capabilities.
- Review CSI provisioner/node logs and Kubernetes events.
- Correct the auth entity/caps and retry the workload.

---

## RB-15 — R15: MDS crash after restart/OOM

**Typical evidence:** MDS crashes or restarts correlated with OOMKilled
events.

**Checks:**
- Verify daemon memory limits and cache sizes.
- Review pod termination reasons and MDS logs.
- Check whether a restart loop is in progress.

---

## RB-16 — R16: Progressive capacity exhaustion

**Typical evidence:** growing pool occupancy across history with nearfull
OSDs.

**Checks:**
- Plan expansion before reaching critical thresholds.
- Verify which pools are consuming capacity.
- Check expected growth and scrub/backfill headroom.

---

## RB-17 — R17: Manual sizing inconsistent with autoscaler

**Typical evidence:** autoscale disabled, targets exceeded and high pool
occupancy.

**Checks:**
- Review pool targets and autoscale mode.
- Align manual `pg_num`/autoscaler configuration with capacity.
- Wait for PG rebalancing after changes.

---

## RB-18 — R18: Daemon not restarted after crash

**Typical evidence:** stopped daemons and recent log errors.

**Checks:**
- Inspect orchestrator state and daemon logs.
- Start the daemon through the orchestrator.
- Verify host health and dependencies.

---

## RB-19 — R19: Empty NFS cluster with module disabled

**Typical evidence:** an NFS cluster with no exports and the `nfs` module
disabled.

**Checks:**
- Confirm whether NFS is expected on this cluster.
- Enable the module only if the service is actually needed.
- Otherwise remove/ignore the empty NFS cluster.

---

## RB-20 — R20: HEALTH transition with latency jump

**Typical evidence:** HEALTH state changed between snapshots and OSD
latency jumped between the baseline and the second sample/history.

**Checks:**
- Correlate timestamps of the health transition, samples and operations.
- Verify whether the jump is transient or persistent.
- Do not start repair actions until the timeline is understood.
