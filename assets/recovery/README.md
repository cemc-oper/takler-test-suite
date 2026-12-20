# Offline S4 control

`s4.json` separates the earlier capacity run from the released service, CLI,
suite and downstream dependencies. Its SHA-256 values identify one frozen
Linux x86-64 CPython 3.14.3 build. A rebuild or an S5 candidate needs a new
manifest. Never assign it the release role on the strength of an API number.

In an owner-only directory outside the checkout, put the five source archives
in `458-sources`, the three original wheels in `458-dist`, the three Go
executables at the root and the extracted scheduler, CLI and suite in `source`,
`go` and `suite`. Install the suite's locked workflow dependencies into `env`,
replace the editable service and its binding with those wheels and run
`uv pip check --python "$OLD/env/bin/python"`. From the current suite root run

```bash
"$OLD/env/bin/python" -IB src/takler_test_suite/recovery/baseline.py "$OLD" "$SCENARIO_ORVIX_BIN" "$PRIVATE/s4.json"
```

The private report records actual origins and dependencies. The committed
checkpoint contains a single queued plain task and no credentials.
`commands.json` records S4 status, blocked Run, legacy resume, Run, Init and
Complete. Only the newly allocated attempt is substituted. The replay does
not open listeners or submit jobs. The S4 resume result must never be used
as the expected outcome for an unapproved S5 recovery.

## Local acceptance journal

The suite's `recovery.receipts.Journal` represents a single trusted local
submitter in one business window. Set `scope` to a unique system, run time,
time zone and iteration identifier. An execution belongs to one path within
that scope and has a definition generation, attempt and submission ticket.
Two independent acceptances for that business key require investigation.
The job number is scoped to the submitter. The execution unit additionally
includes the Linux boot ID, PID and kernel start tick.

Each atomic replacement covers the whole history from sequence 1 through
`through`. Even an empty history has a final page. A revision hashes compact,
sorted, ASCII-escaped JSON without `observed_ns`, `utc_ns` and `revision`. The receipt age uses the current Linux boot ID and CLOCK_BOOTTIME in nanoseconds. UTC is diagnostic only. The digest
detects drift. Ownership and a preconfigured private source establish trust.
Only seal a snapshot with `fenced=True` once no old submitter can create
another job. A new receipt invalidates this assertion. Tests deliberately
modify receipts, including resealed corruptions. The fixture keeps raw job
birth, product, kernel exit and cleanup in a separate private directory.
A cleanup exit supplies no terminal receipt. Never use production jobs here.

## Recovery and handoff controls

Use the suite from S5.1.8 for this comparison. Run with the isolated release
interpreter after verifying it above. All child services must load the native
library recorded in the release report. Keep the original control batch even
if a case fails. Use fresh owner-only directories for repeats.

```bash
export PYTHONPATH=src
"$OLD/env/bin/python" -B -c 'from takler_test_suite.recovery.controls import frozen, json; print(json.dumps(frozen(), indent=2))' > "$PRIVATE/inputs.json"
"$OLD/env/bin/python" -B reproduce.py --selection selections/s4-recovery.toml --runs-dir "$PRIVATE/control" --workers 1
"$OLD/env/bin/python" -B -m takler_test_suite.recovery.controls "$PRIVATE/control" "$PRIVATE/s4.json" > "$PRIVATE/audit.json"
"$OLD/env/bin/python" -B -c 'import json, sys; assert json.load(open(sys.argv[1])) == json.load(open(sys.argv[2]))["inputs"]' "$PRIVATE/inputs.json" "$PRIVATE/audit.json"
```

`budget.toml` fixes the expected number of job identities, peak if asserted,
and service exit codes in order. RCV-002 ends with an expected refusal and
RCV-003 interrupts only the owned service. Check the audit separately from
the scenario verdict. `old_peak_pass` applies the earlier polling test to
the same samples, even when the kernel evidence narrows the interval. A
null value means the original scenario had no peak requirement. A clock
change or a sampling gap makes UTC timing inconclusive. A birth or exit
that cannot be verified prevents the audit from passing.

For capacity experiments, keep the limits in `budget.toml` and record the
actual load, largest sample gap and cleanup separately for every window.
The observation budgets are test limits. Operational loss and recovery
time objectives remain open.
