# Release verification

## Published 1.0.0

PyPI published the `1.0.0` wheel and sdist. The installed wheel's package contents matched reviewed commit `c3aa4d4cc93b98461cf21d80b375c130291efef6` after normalizing line endings. The Python 3.10–3.14 installed-wheel suite passed. Python 3.14 passed all 82 tests with native Task Scheduler integration, including a disposable task that launched its intended `pythonw.exe`. The release handoff recorded no PyPI provenance for these files. [PyPI 1.0.0](https://pypi.org/project/laptopscheduler/1.0.0/) · [Reviewed source](https://github.com/seaweed8888/laptop-schedueler/tree/c3aa4d4) · [CI run](https://github.com/seaweed8888/laptop-schedueler/actions/runs/41406027155)

Three saved hardware-helper reports from November 2, 2026 recorded normal execution and a forced process restart. The interrupted run retained its ID and succeeded on attempt 2. The next reports retained 65 known successes. Across a separate 17.66-second observed restart gap, `all` processed nine missed occurrences, `latest` processed one, and `skip` processed none within the gap. The physical cause of that restart was unrecorded.

## 1.0.1 candidate

The candidate includes UTC boundary and lifecycle fixes, bounded reconciliation with decision reasons, shared prerequisite probes, schema-3 migration and maintenance, and a read-only operator surface. Windows logon tasks keep their existing token, account, and action. Job defaults remain one active worker, current-user logon startup, and the existing catch-up and pause policies. The [operator guide](operators.md) documents opt-in policies, command/process behavior, and the API and CLI.

The build job makes a wheel from its source distribution. CI pins test and publish checkouts to the build commit so a moved release tag cannot change the source used by a later job. CI installs the same wheel into Windows Python 3.10–3.14 environments and runs the native and deterministic suites. A dependency matrix checks the supported APScheduler minimum and latest release. A Linux job verifies that preview works and runtime setup produces a side-effect-free unsupported-platform error. `tools/verify_release.py` compares version metadata and packaged resources against source and records the source commit and SHA-256 of both archives. CI retains the digests and test results as run artifacts.

`tests/fixtures/schema1.sqlite3` comes from the installed published wheel. It contains an interrupted claim, terminal and pending work, disabled and paused declarations, timezone, and startup token. Migration tests compare the original persisted state with the upgraded ledger and verify recovery and idempotent reopen. Fault injection verifies the original schema and rows survive an aborted transition. Backup and restore tests use an open WAL ledger and then recover under exclusive ownership.

### Hardware acceptance

Use the [disposable helper](hardware-testing.md) from the reviewed build. Save per-scenario evidence including the actual power or account action, native task result, ledger heartbeat, observed run IDs, UTC times, and attempt counts.

| Check | Evidence required | Candidate status |
|---|---|---|
| Current-user logon | Fresh handshake for the intended app/module and installed interpreter after actual sign-out and sign-in | Disposable native task launch exercised. Physical sign-in pending. |
| Powered-off catch-up | More than 100 missed occurrences across all policies, with unchanged known successes | Deterministic tests exercised. Powered-off laptop run pending. |
| Sleep/resume | Same worker and in-flight attempt survive sleep, with catch-up after resume | Ownership and recovery tests exercised. Physical sleep/resume pending. |
| Idle sleep and explicit power | Held idle timer during a bounded attempt, restored idle sleep after success and failure, observed lid behavior | Native calls exercised. Physical power observations pending. |
| Connectivity and AC | Deferred jobs keep zero attempts, then resume when eligible. Observe AC unplug during a running job and distinguish destination outages from Windows Internet readiness. | Probe deferral and worker progress tested. Physical transitions pending. |
| Failure and restart | Recover a forcibly interrupted run and preserve its identity, retry budget, and prior successes | Exercised with a disposable worker. |
| Installation | Standard-user setup, quoted/Unicode paths, moved venv, and owned-task cleanup | Native registration and cleanup exercised. Physical standard-user qualification pending. |

### Upgrade and rollback

Stop the current worker cleanly. Use the new CLI to back up the old ledger before constructing the upgraded scheduler. Inspect the backup and keep it in the same per-user access scope. Then install the new wheel in the worker's existing venv and start the same application.

```powershell
laptopscheduler --database C:\State\ledger.sqlite3 backup C:\PrivateBackups\before-1.0.1.sqlite3
laptopscheduler --database C:\State\ledger.sqlite3 history --limit 20
```

On first open, the worker upgrades schema 1 or 2 to schema 3 atomically. Pending runs retain their captured invocation and retry details. Known successes retain their occurrence keys. Existing healthy tasks need no re-registration. If the venv moves, uninstall the owned task using the original ledger and reinstall from the new venv.

For rollback, stop the worker, keep a verified copy of the current ledger, restore the pre-upgrade backup under exclusive ownership, and reinstall the old wheel before restarting. Work committed since the backup can require destination-side reconciliation. A process death can repeat an external effect even with a durable SQLite ledger. The package's power requests apply during active work and follow Windows policy. [Upgrade and backup commands](operators.md#maintenance)

### Publish

1. Complete hardware acceptance for the reviewed commit. Check the final versions and review the CI evidence files and digests.
2. Confirm PyPI project rights and configure the trusted publisher for GitHub owner `seaweed8888`, repository `laptop-schedueler`, workflow `publish.yml`, and environment `pypi`.
3. Configure the `pypi` GitHub environment with a release reviewer and set `PYPI_OWNERSHIP_VERIFIED=true` after the account setup is verified.
4. Tag the reviewed commit `v1.0.1` and dispatch **Publish accepted release** with that tag and `hardware_validated=true`. Publication rechecks the exact tag and digests before uploading the tested distributions through OIDC.
5. Record the public PyPI release URL, published digests, and attestation availability alongside the CI evidence.

The candidate is pending physical acceptance and release approval. [PyPI trusted publishing](https://docs.pypi.org/trusted-publishers/using-a-publisher/) · [PyPI attestations](https://docs.pypi.org/attestations/producing-attestations/)
