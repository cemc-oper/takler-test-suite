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
