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
