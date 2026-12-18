# Full monitoring inputs and baseline

Use [qualification.toml](qualification.toml) with the exact [monitor](monitor-matrix.csv) and [workflow](workflow-matrix.csv) tables. Run from the suite root in an environment with the test and scenario dependencies and the paired native module. Validate the hashes before starting a service.

```sh
python -B -m takler_test_suite.harness.monitoring.qualification
umask 077
runs=$(mktemp -d)
python -B -m takler_test_suite.harness.monitoring.legacy "$runs/small"
python -B -m takler_test_suite.harness.monitoring.legacy "$runs/pilot" --large --pilot six
python -B -m takler_test_suite.harness.monitoring.legacy "$runs/legacy" --large
python -B -m takler_test_suite.harness.monitoring.legacy_report "$runs/legacy" > "$runs/legacy.csv"
```

Use the baseline Takler source and native wheel in the manifest. The suite adds the measurement tools to the unchanged CAP-005 tree and service fixture. The application, service and reader all use local loopback gRPC without credentials or TLS on a stationary tree. Each read starts a fresh client process and server. The small fixture has 16 nodes. The large fixture uses the EPS reads graph with no writes, 106,300 leaves and 112,643 nodes including the root. Trial zero warms the host. Trials one through three are measured independently in the same order.

The summary includes one live detail with four groups. The next two paths stream validated exports, first summary/runtime/parameters and then all six groups. The TUI runs the real Textual app with a headless terminal, waits for the first flow on screen and requests one manual refresh. Only the initial summary and root details are available at startup. The TUI's installed column measures receipt of the summary. Its read column ends at the composed screen. For exports it ends after iteration and cancellation. The RPC total includes refresh in the terminal case. Times come from CLOCK_MONOTONIC_RAW. Peak RSS comes from Linux rusage, summed RSS and CPU ticks from periodic process samples. The latter can miss short peaks. Keep raw RPC timing and process records private. The old interfaces cannot prove continuous six-group catch-up or scheduler wait reasons.

The monitor matrix runs M01 through M24 once per round in ascending order with the same round reference. Only the monitor transport varies. Cold readers request the root one second before the first due input. Steady readers install the baseline and catch up before measurement. Every reader in a four-reader group has its own connection, with two operator identities split evenly. Endpoints use loopback without TLS. The nominal 250 ms poll is independent of screen redraw. Grade the first installation, backlog and all steady changes per reader. Include dispatch delay in every endpoint latency. Never substitute warmups for missing formal trials.

The local workflow matrix uses both [forecast definition routes](../forecast/README.md). Each row starts a fresh service. Four expected failures, four initial timeouts and four immediate successes require 44 real local jobs in all. Confirm artifacts as well as status. These local gates make no prediction about production deadlines.

[Recorded baseline](legacy.csv) includes the warmups. The six-group export took 10.247 to 11.099 seconds in the three measured windows. This is a local reference, with no writer overlap or resident reader.
