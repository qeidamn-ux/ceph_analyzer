# Security Policy

## Supported Versions

| Version | Supported |
|---------|-----------|
| 8.9.x   | Yes       |
| < 8.9   | No        |

## Reporting a Vulnerability

If you discover a security vulnerability, please report it responsibly:

1. **Do NOT open a public issue.**
2. Send an email to the project maintainer with:
   - A description of the vulnerability
   - Steps to reproduce
   - Potential impact
3. You will receive an acknowledgment within 48 hours.

## Security Measures in This Project

### Credential Redaction

The data collector (`collect.sh`) removes secrets from **every** file of the
snapshot before it is published, archived or sent: Ceph keys, credentials in
URLs, and the values of options and fields whose name suggests a password, key,
token or credential. A file that cannot be processed is deleted; if the step
fails, the snapshot is discarded. Details and limits are in
[docs/collector.md](docs/collector.md#security).

Up to and including 8.9.0 only `auth.json` was redacted. Older archives may hold,
in clear text, passwords and keys from `ceph config dump` and from the audit log:
delete them and rotate those credentials. Files collected with
`collect.sh --manual` are not redacted.

### No Runtime Network Access

The analyzer (`analyze.py` and `history_analyze.py`) operates entirely
offline on previously collected JSON files. It makes no network
connections, API calls, or DNS lookups.

### Data Handling

- Collected snapshots may contain cluster topology, OSD identifiers,
  pool names, and health check messages. These are operational metadata,
  not user data, but should still be treated as confidential.
- The `.gitignore` excludes `data/latest_run/` and `data/history/` to
  prevent accidental commits of real cluster data.
- The snapshots in `tests/fixtures/` come from a disposable lab cluster and are
  anonymised.

### Collector Hardening

- **Timeouts**: every Ceph and kubectl command has a configurable timeout
  (`CMD_TIMEOUT`, default 30s), and the whole run has a limit (`MAX_RUNTIME`,
  default 20 minutes).
- **File locking**: `flock` prevents concurrent collector runs from
  writing to the same snapshot.
- **SCP transfer**: uses key-based authentication with
  `StrictHostKeyChecking=accept-new` and `BatchMode=yes`.

## Best Practices for Users

1. **Never commit** real cluster snapshots to a public repository.
2. Review `auth.json`, `config_dump.json` and `ceph_log.json` before sharing a
   snapshot: a secret under an unusual name is not recognised.
3. Store snapshots with appropriate filesystem permissions (0700).
4. When sharing snapshots for debugging, remove or redact pool names
   and hostnames if they reveal internal infrastructure details.
