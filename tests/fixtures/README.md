# Test fixtures

`snapshots/` holds snapshots taken with `collect.sh` from a disposable Ceph
Squid 19.2.3 lab cluster (3 MONs, 2 MGRs, 4 OSDs, 2 MDSs), one per situation.
They exist so that the parsers are tested against what Ceph really prints, not
against what we believe it prints.

| Directory | Situation |
|---|---|
| `healthy` | `HEALTH_OK` |
| `config_flags` | deep scrub off, autoscaler off with a target that is too low, all still `HEALTH_OK` or low severity |
| `nfs_crash` | NFS pool with the `nfs` MGR module off, one new crash |
| `osd_down` | one OSD out of four stopped |
| `backfill_toofull` | one OSD out, remaining OSDs above the backfillfull ratio |
| `mon_down` | one MON out of three stopped |
| `mds_cache` | MDS cache above its limit |
| `mgr_hung` | the active MGR is alive for the MONs but does not answer |
| `mgr_down` | no active MGR, OSDs above the backfillfull ratio |
| `no_quorum` | two MONs out of three stopped |

What was changed after the collection: host names, addresses, `fsid` and
hardware details are replaced, and large sections that no module reads (MGR
module options, most PG counters, older log lines) are removed. The remaining
field names and values are the original ones.

**Never add a snapshot of a production cluster here**, not even a redacted one:
host names, addresses, pool names and client names stay in it.
