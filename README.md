# kirk-rs

Kirk is an all-in-one Linux testing framework. This repository is a Rust workspace (`cargo`) that runs LTP-style test suites against a System Under Test (SUT) reachable through a communication channel.

## Workspace

| Crate | Purpose |
|---|---|
| `kirk-cli` | `kirk` binary: argument parsing, validation, session wiring |
| `kirk-core` | Shared `Test`/`Suite` types, result counters, error enum |
| `kirk-plugin` | Minimal `Plugin` trait (setup, config help, boxed clone) |
| `kirk-com` | `ComChannel` trait plus the in-process channel registry |
| `kirk-com-shell` | Local shell execution channel (`/bin/sh -c`) |
| `kirk-com-ssh` | SSH execution channel |
| `kirk-com-qemu` | QEMU guest-serial execution channel |
| `kirk-com-ltx` | LTX msgpack-over-FIFO execution channel |
| `kirk-sut` | SUT abstraction with host probes, taint tracking, fault injection |
| `kirk-ltp` | LTP framework: runtest parsing, suite discovery, result parsing |
| `kirk-scheduler` | Test and suite schedulers (parallelism, timeouts, retries) |
| `kirk-session` | Session orchestration: filtering, iteration, restore, export |
| `kirk-events` | Async event registry backing UI, monitor, and hooks |
| `kirk-support` | Temp dirs, file I/O, JSON report export, monitor, console UIs |

## Prerequisites

- Rust toolchain that supports `edition = "2024"` with `cargo`.
- A writable temporary directory (default `/tmp`, must exist).
- An LTP tree at `$LTPROOT` or `/opt/ltp` with `runtest/*` files for suite runs.
- QEMU binaries and image files for QEMU runs; a reachable SSH server with `known_hosts` for SSH runs; a FIFO pair for LTX runs.

## Build and test

```bash
cargo build
cargo test
cargo run -p kirk-cli -- --help
```

## Usage

```text
kirk [OPTIONS]
```

The console UI mode follows `--workers` and `--verbose`: more than one
worker selects the parallel UI (per-test progress counters, e.g. `(2/5)`),
otherwise `--verbose` selects the verbose UI (full command plus a
pass/fail/broken/skipped/warning summary per test), and the default is the
simple UI (one line per test).

General options:

- `-v, --verbose`: verbose output.
- `-n, --no-colors`: disable colors.
- `-d, --tmp-dir <TMP_DIR>`: temporary directory (default `/tmp`).
- `-r, --restore <RESTORE>`: restore a session from a directory containing an `executed` file.
- `-o, --json-report <JSON_REPORT>`: write a JSON report to a path that must not exist yet and whose parent directory must exist.
- `-m, --monitor <MONITOR>`: write the latest event as a single-line JSON document to a file whose parent directory must exist.

Configuration options:

- `-C, --com <COM>`: communication channel parameters, repeatable, as `name:key=value:...`. `--com help` lists supported channels.
- `-u, --sut <SUT>`: System Under Test parameters (default `default`). `--sut help` lists supported SUTs.
- `-s, --skip-tests <SKIP_TESTS>`: skip tests matching a regex.
- `-S, --skip-file <SKIP_FILE>`: skip file with one regex per line; blank lines and `#` comments are ignored.

Execution options:

- `-f, --run-suite [<RUN_SUITE>...]`: suites to run.
- `-p, --run-pattern <RUN_PATTERN>`: regex selecting tests within the suites; requires `--run-suite`.
- `-c, --run-command <RUN_COMMAND>`: run a single command instead of suites.
- `-T, --suite-timeout <SUITE_TIMEOUT>`: per-suite timeout (default `1h`).
- `-t, --exec-timeout <EXEC_TIMEOUT>`: per-execution timeout (default `1h`). Durations accept `30s`, `4m`, `5h`, `20d`; a bare number means seconds.
- `-R, --randomize`: randomize test execution order.
- `-I, --runtime <RUNTIME>`: session runtime (default `0`, meaning run once). Accepts the same duration format as the timeouts. Repeated rounds are named `suite[1]`, `suite[2]`, ... (1-based).
- `-i, --suite-iterate <SUITE_ITERATE>`: repeat suites N times (default `1`); repeats are named `suite[0]`, `suite[1]`, ... (0-based).
- `-w, --workers <WORKERS>`: parallel workers (default `1`).
- `-W, --force-parallel`: force parallel execution of all tests.
- `-F, --fault-injection <FAULT_INJECTION>`: fault-injection probability `0-100` (default `0`).
- `--fault-interval <FAULT_INTERVAL>`: fault-injection interval (default `1`).
- `-O, --optimize-sut`: query SUT host info in parallel where the channel allows it.
- `-D, --dry-run`: list selected tests without executing them.
- `--shard <INDEX>/<TOTAL>`: run only a subset of tests (e.g. `1/4`); `1 <= INDEX <= TOTAL`.

## Channels and SUTs

All channels are statically linked into the `kirk` binary. (Dynamic channel plugins were tried and removed: every channel needs the tokio reactor, and a dylib links its own tokio copy whose runtime-context thread-locals cannot see the host runtime. Sharing one tokio would require a dylib-shim build for the whole workspace.)

`--com help` reports the channels wired into the CLI:

```text
--com option supports the following syntax:

	<name>:<param1>=<value1>:<param2>=<value2>:..
```

The `shell` channel runs commands locally through `/bin/sh -c` (matching upstream's `asyncio.create_subprocess_shell`), so runtest entries and probes may use expansion, `&&`, pipelines, and redirection; it takes no configuration. The `ssh`, `qemu`, and `ltx` channels take per-channel parameters; see each channel's `config_help` via `--com help`.

`--sut help` reports the SUTs wired into the CLI. The `default` SUT takes one key:

```text
com: Communication channel name (default: shell)
```

Additional channels are attached with repeated `--com` flags and referenced by SUT config; a channel instance is cloned with `id=<name>`.

## Test selection and execution

At least one of `--run-suite` or `--run-command` is required. `--run-pattern` filters tests inside the given suites. Skip rules combine the `--skip-tests` regex with the `--skip-file` entries. A suite run requires the named runtest file under `<ltp-root>/runtest/<name>`; an optional `metadata/ltp.json` caps at 8 MiB.

`--shard <index>/<total>` partitions each suite round-robin: the test at position `i` runs when `i % total == index - 1`. Sharding applies after `--run-pattern` and the skip filters and before `--restore`. Suites left with no tests by filtering, sharding, or restore are not scheduled and do not appear in `results.json`.

Non-parallelizable tests always run sequentially; parallelizable tests run in batches of up to `--workers` concurrent tests, with the kernel taint state checked after each batch and the rest of a batch cancelled on a kernel error. A channel that cannot run commands in parallel (such as `qemu`) always runs with one worker. `--force-parallel` runs everything concurrently. `--workers 1` runs everything sequentially.

Timeouts: a per-test expiry records a timeout result; a kernel timeout also triggers SUT restart handling. A per-suite expiry marks leftover tests as `CONF` and emits a `suite_timeout` event.

## Sessions, restore, and reports

Each run appends `suite::test` lines to an `executed` file under the session temp dir. `--restore <dir>` reads that file and skips already-executed tests. When tests execute, the session writes `results.json` into the session temp dir and additionally to `--json-report` when given. `--monitor` rewrites a single-line `{"type", "message"}` JSON document on every event, one schema per event type (matching upstream's `_test_to_dict`/`_suite_to_dict` shapes) — the file always reflects only the most recent event. Kernel panic, taint, and SUT-not-responding conditions are reported as events and reflected in results.

## Intentional differences from upstream

- **Static channels only**, no `--plugins` flag (see "Channels and SUTs" above for why dynamic loading was removed).
- **Independent versioning.** This crate's version is not kept in sync with upstream's Python package version.
- **Additional hardening kept over upstream:** path validation (traversal rejection) on fetched files and the JSON monitor/report paths, output-size caps on captured command output and fetched files, SSH host-key verification, and safer error boundaries. These are only relaxed when a compatibility test proves they block required behavior (e.g. the `shell` channel's move to real `/bin/sh -c` execution).

## Exit codes

- `0`: success.
- `1`: session failure.
- `2`: argument or validation error.
- `130`: interrupted (Ctrl-C).

## License

Licensed under the GNU General Public License v2.0 or later (`GPL-2.0-or-later`).
See [COPYING](COPYING) for the full text.
