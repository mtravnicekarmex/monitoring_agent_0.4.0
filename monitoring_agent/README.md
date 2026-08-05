# Monitoring agent test project

This is the independent read-only observer for `OPS-002`. The test bundle is
designed to be opened and managed as its own small PyCharm project on the
remote supervision workstation. It is not registered for automatic startup
and does not replace existing scheduler alerts.

## Project contract

The remote project contains:

- `run_monitoring_agent.py`, the only operator entry point;
- `register_monitoring_agent_task.ps1`, a separately gated, idempotent Windows
  Scheduled Task registration helper with `-WhatIf` support;
- the `monitoring_agent/` standard-library package;
- `.env.example`, the complete non-secret configuration template;
- `.gitignore`, which excludes the real `.env`, PyCharm state, Python caches,
  virtual environments, and local agent state;
- bundle manifests for offline integrity verification.

The real `.env` exists only on the supervision workstation. It contains all
runtime values, including the private HTTPS base URL and monitoring bearer
credential. The program reads the file directly; it does not require the
operator to create persistent or session-level environment variables.

Never commit, bundle, display, transmit, or paste the real `.env`. Restrict
its Windows ACL to the operating identity and `SYSTEM` before any automatic
startup registration.

## First setup in PyCharm

1. Open the extracted bundle root as a PyCharm project.
2. Select CPython 3.14. No third-party package installation is required.
3. Copy `.env.example` to `.env`.
4. Edit `.env` locally and replace the private base URL and bearer placeholder.
5. Keep `MONITORING_AGENT_MODE=test`.
6. Use a state directory outside the extracted code directory. A new empty
   directory is mandatory when migrating from a pre-0.6 bundle; an existing
   observation-contract-2/lifecycle-contract-1 state from `0.6.0-test` is
   compatible with `0.6.1-test` and should be retained for continuity.

Validate without network access or state writes:

```powershell
py -3.14 run_monitoring_agent.py --check-config
```

Expected safe output:

```json
{"endpoint_count":3,"env_contract_version":1,"event":"configuration_valid","mode":"test"}
```

Run one foreground HTTPS cycle:

```powershell
py -3.14 run_monitoring_agent.py --once
```

Start continuous foreground polling for interactive testing:

```powershell
py -3.14 run_monitoring_agent.py
```

Audit existing agent-owned state without network access or state writes:

```powershell
py -3.14 run_monitoring_agent.py --audit-state
```

Audit contract version 4 prints only versioned aggregate counts, retry
invariants, inferred cycle transitions, serialized timing checks, the latest
heartbeat status, and sanitized diagnostics for the longest cycle and the
largest interval. It distinguishes a long-running cycle from an unexplained
between-cycle or wall-clock discontinuity within one process run. Intervals
that cross a `run_id` boundary are reported separately as `cross_run_*`
diagnostics and never affect scheduled interval, early-start, late-start, or
overlap findings. It also reports aggregate process starts, clean and unclean
restart transitions, abandoned runs, incomplete cycles, and lifecycle
consistency without exposing raw timestamps or IDs.
It never prints the `.env`, state path, bearer, observer instance, process ID,
cycle/observation IDs, timestamps, endpoint payloads, or raw JSONL records.
Each process creates a new random `run_id`. Observation contract 2 records the
run, cycle identity, and per-run cycle sequence. The append-only local
`observer_lifecycle.jsonl` records process starts and controlled stops, while
the atomic heartbeat remains the latest-state snapshot. The audit never
renders the recorded run ID or PID. Historical heartbeat transitions remain
an explicit gap; process-run history is available only for 0.6 state created
after this contract was installed.

The PyCharm run configuration uses `run_monitoring_agent.py` as the script,
the extracted bundle root as the working directory, and either `--once` or no
parameters. Do not copy `.env` values into the PyCharm run configuration.

## Polling and self-health contract

The initial `.env.example` defines:

- serialized 60-second start-to-start cycles plus 0-5 seconds random jitter;
- a three-second request timeout and at most three attempts;
- exponential 0.5/1.0-second backoff only for connection errors and timeouts;
- no retry for HTTP authorization/status errors, invalid JSON, or schema
  errors;
- approved HTTP 503 readiness retained as application evidence, not a
  transport failure;
- agent heartbeat written as `polling` at cycle start and `healthy` or
  `degraded` at completion;
- target scheduler degradation kept separate from observer self-health.

The client calls only the compiled-in GET allowlist. It has no manual-job,
database, shell, process-control, application-write, model, email, or external
delivery capability.

## Scheduled Task review gate

The bundle contains a registration helper, but the task is not registered by
extracting or running the observer. Preview its validated paths and intended
mutation without registering anything:

```powershell
.\register_monitoring_agent_task.ps1 -WhatIf
```

Actual registration remains a separate explicit approval. The reviewed
default uses the bundle's `.venv\Scripts\python.exe`, an explicit working
directory, the `SYSTEM` service identity, an `AtStartup` trigger,
`StartWhenAvailable`, one-minute failure restarts, and `IgnoreNew` duplicate
handling. No bearer, URL, or `.env` value appears in the task command line.
Before approval, verify that `SYSTEM` can read the ACL-restricted `.env`, write
the configured state directory, and execute the project and virtual
environment. Rollback is removal of the named `MonitoringAgentTest` task; it
does not delete code, `.env`, or state.

## Synthetic scenarios

The optional loopback-only synthetic server supports:

- `healthy`;
- `scheduler_stopped`;
- `readiness_unavailable`;
- `unauthorized`;
- `invalid_schema`.

It refuses non-loopback binds and exposes no mutation endpoint.

## Bundle build

Build the reviewed explicit-allowlist ZIP without staging unrelated files:

```powershell
.\.venv-production\Scripts\python.exe `
    scripts\build_monitoring_agent_bundle.py `
    --version 0.6.1-test `
    --created-date 2026-08-05 `
    --output artifacts\monitoring_agent\monitoring-agent-0.6.1-test.zip
```

The builder uses deterministic ZIP metadata. It includes `.env.example` but
rejects any design that would include the real `.env`, state, logs,
credentials from an operating station, PyCharm workspace state, or repository
metadata.

## Source-repository verification

Run this before packaging from the full source repository. The standalone
remote project does not include the test suite.

```powershell
.\.venv\Scripts\python.exe -m pytest tests\test_monitoring_agent.py -q
```

Automatic Windows startup remains unregistered until separately approved.
Use the same `run_monitoring_agent.py` entry point for foreground validation,
the `-WhatIf` preview, and any later reviewed Scheduled Task registration.
