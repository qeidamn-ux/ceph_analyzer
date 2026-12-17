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

The data collector (`collect.sh`) automatically redacts sensitive fields
from `auth.json` before packaging snapshots. The following field names
are scrubbed: `key`, `keyring`, `secret`, `token`, `password`,
`passphrase`, `private_key`, `api_key`.

If `auth.json` cannot be parsed as valid JSON, its contents are replaced
entirely with an empty safe document.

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
- The sample data in `data/sample/` is entirely synthetic and contains
  no real cluster information.

### Collector Hardening

- **Timeouts**: every Ceph and kubectl command has a configurable timeout
  (`CMD_TIMEOUT`, default 30s) to prevent the collector from hanging.
- **File locking**: `flock` prevents concurrent collector runs from
  writing to the same snapshot.
- **SCP transfer**: uses key-based authentication with
  `StrictHostKeyChecking=accept-new` and `BatchMode=yes`.

## Best Practices for Users

1. **Never commit** real cluster snapshots to a public repository.
2. Review `auth.json` after collection to verify redaction.
3. Store snapshots with appropriate filesystem permissions (0700).
4. When sharing snapshots for debugging, remove or redact pool names
   and hostnames if they reveal internal infrastructure details.
