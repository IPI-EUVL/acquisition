# IPI EUV Acquisition

`ipi-euv-acquisition` is the standalone pulse-resolved digitizer service used by chamber control.

## Local simulator

Install the package with its development dependencies, then run:

```powershell
euv-acquisition-sim --spool C:\temp\euv-acquisition-spool
```

The service listens on `127.0.0.1:11760` for control and pulse reports, and `127.0.0.1:11761` for HDF5 artifact transfer. Override either port with `--control-port` or `--artifact-port`.

The simulator opens a small control window by default. Use it to turn the simulated laser or chopper off, or clear `PLL locked` to block EUV while preserving the trigger cadence. Closing the window stops the simulator; use `--no-control-gui` for unattended runs.

The simulator follows the chamber's versioned laser timing state by default and fails closed before the first timing update. It uses `ECS_HOST` or `127.0.0.1` for DDS, and defaults to the chamber Laser Sync Controller UUID. `--dds-host` and `--laser-subsystem-uuid` override those values. Use `--standalone-timing` only for isolated simulator tests that should continuously model a nominal transmitting laser. Manual controls remain fault-injection overrides in either mode.

This simulator models the authoritative pulse digitizer. Use the separate
Siglent simulator below to exercise `chamber-siglent-recorder`.

When the simulator runs headless on the Red Pitaya, chamber control can operate its laser, chopper, and PLL fault gates through the acquisition controller's DDS interface. The simulator advertises this capability in acquisition status; the hardware service does not, so simulator-control commands fail closed against the physical ADC source.

Capture sessions are tagged as `experiment` or `diagnostic`. Experiment artifacts retain the existing acknowledge-then-release lifecycle. Diagnostic clients may purge each verified, acknowledged snapshot immediately and may discard only a stopped diagnostic session; these commands reject experiment sessions so test cleanup cannot remove exposure data.

The Red Pitaya adapter is isolated in `euv_acquisition.sources.red_pitaya`; it is tested with a fake API locally and must be validated against the STEMlab hardware before authoritative use.

## Siglent observer service

For a local two-source rehearsal, run the authoritative simulator above on
`11760`/`11761`, then run the Siglent sequence simulator on its dedicated
`11762`/`11763` ports:

```powershell
euv-acquisition-siglent-sim `
	--spool C:\temp\euv-siglent-sim-spool
```

The defaults match the verified physical geometry: source ID
`siglent-simulator`, 100 MHz effective sample rate, 1000 points per frame, 250
frames per sequence, and a 96 Hz trigger cadence. The simulator uses the same
isolated capture worker, atomic sequence envelopes, TCP protocol, HDF5 schema,
and historical Siglent native analysis as the physical service. `--seed` makes
waveform noise repeatable; pulse shape and cadence can be adjusted with
`--baseline-volts`, `--noise-stddev-volts`, `--amplitude-volts`,
`--center-seconds`, `--width-seconds`, and `--trigger-rate-hz`.

Run either `euv-acquisition-siglent-sim` or `euv-acquisition-siglent`, not both,
because they deliberately expose the same service ports.

Install the TCP/IP VISA dependencies in the process-computer environment:

```powershell
python -m pip install -e ".[siglent]"
```

Run `euv-acquisition-siglent` on a computer that can reach the scope. The
service defaults to dedicated control/artifact ports `11762` and `11763` and
does not open or arm the scope until an observer client starts a capture. Use a
dedicated spool that is not shared with the authoritative acquisition service.

`--sample-rate-hz` is the effective exported waveform rate. The service
requests a hardware rate equal to that value multiplied by
`--waveform-interval`, then validates the returned preamble on every transfer.
For the IPI SDS2204X HD at its current 1 microsecond/division, 10k-point,
interval-10 setup, the verified effective geometry is 100 MHz and 1000 points:

```powershell
euv-acquisition-siglent `
	--spool C:\ProgramData\IPI\euv-siglent-spool `
	--visa-resource "TCPIP0::10.11.13.220::5025::SOCKET" `
	--source-id "SDS2HBAX900425" `
	--sample-rate-hz 100000000 `
	--points-per-frame 1000
```

The source ID is durable identity and must exactly match the companion chamber
observer command and calibration binding. Confirm the post-configuration
preamble with one controlled capture before relying on a different scope
timebase, memory depth, sample rate, or waveform interval.

## Capture pipeline and telemetry

Capture uses one hardware producer, one ordered analysis worker, one persistence worker, and one FIFO control writer. Socket and HDF5 latency therefore do not sit on the hardware capture path. A queue overflow or worker failure stops new intake, drains work already accepted where possible, retains the spool, and records one terminal reason.

The service `status` response includes bounded `pipeline_metrics`. Chamber control polls it once per second and forwards it in `acquisition_status`; Capture Diagnostics shows:

- requested and effective capture mode, including any fallback reason;
- average accepted pulse rate and cumulative accepted count;
- current/high-water/capacity values for capture, persistence, and control queues;
- p95 hardware-read, capture-wait, analysis, snapshot-write, and trigger-to-report timings;
- the terminal pipeline fault, if any.

Timing samples retain only the latest 512 observations per stage. Counters and queue high-water marks cover the current or most recently completed session.

## Red Pitaya service

The hardware server is exposed as `euv-acquisition-red-pitaya`. Its default capture window is 10 microseconds with 1 microsecond of pre-trigger data at 125 MS/s. Starting the server does not open the ADC; chamber control opens it with `start_capture` and maintains the watchdog heartbeat for the duration of an exposure.

The production unit is `deploy/euv-acquisition.service`. It listens on ports 11760 and 11761, stores recoverable HDF5 snapshots under `/var/lib/euv-acquisition/spool`, and sends structured events to the central ECS logger at `10.11.13.1:11751`. Every message is also written to journald, and acquisition continues if central logging is unavailable. The service, analysis, persistence, and network threads are confined to CPU 0. A spawned process owns the Red Pitaya API on CPU 1 under `SCHED_FIFO` priority 20 and forwards captured pulses through a bounded 32-pulse queue. Capture startup fails if affinity or realtime scheduling cannot be established; it never silently falls back to the shared process. Stop signals go to the parent first so it can drain captured IPC data and release the Red Pitaya API before systemd terminates remaining processes. The verified worker PID, CPU, scheduler, and priority are included in `pipeline_metrics.capture_worker`.

The unit explicitly pins `legacy-single-shot`, capture/persistence/control queue capacities of 32/8/512, a 15-second capture-worker startup deadline, a 20-second pipeline startup deadline, a 10-second pipeline drain deadline, and a 30-second systemd stop deadline. A validated site override may select `single-shot` as described below.

### Capture startup and controller updates

Startup has separate deadlines for worker initialization, pipeline readiness, and the controller's command response:

| Operation | Deadline or interval | Configuration |
| --- | --- | --- |
| Red Pitaya capture-worker startup | 15 seconds | `--capture-process-startup-timeout-seconds` |
| Pipeline source startup | 20 seconds | `--pipeline-startup-timeout-seconds` |
| Client `start_capture` response | 35 seconds | `AcquisitionClient.start_timeout_seconds` |
| Other client command responses | 5 seconds | `AcquisitionClient.timeout_seconds` |
| Heartbeats while a command is pending | 1 second | `AcquisitionClient.heartbeat_interval_seconds` |
| Controller inactivity watchdog | 5 seconds | `ServiceConfig.controller_watchdog_seconds` |
| Pipeline draining after stop or failure | 10 seconds | `--pipeline-drain-timeout-seconds` |

The client sends heartbeats while it waits for a command response. The server receives them independently of its serialized command worker, including while the ADC source opens. The five-second watchdog remains active throughout startup and capture. A missing heartbeat or controller disconnect cancels capture; a cancelled startup returns an error after cleanup. The 35-second start response deadline allows the 20-second pipeline startup wait and subsequent bounded draining to complete. A replacement controller is accepted only after the previous command worker and capture workers have finished cleanup.

Deploy this change to both the board service and the process-computer client. On the process computer, `ipi-euv-acquisition` is installed in editable mode from `C:\euvl\euv-acq` in the Python 3.14 environment used by chamber control. Update that checkout with the matching acquisition package source, then restart the **EUV Acquisition Controller** while capture is idle so it imports the revised client. Source-file changes are read from the editable checkout on restart; package installation or import checks must use that same Python 3.14 environment. The board continues to use its separate CPython 3.12 runtime profile.

Focused regression tests cover a healthy startup longer than the ordinary command timeout and watchdog interval, heartbeat loss and disconnect during startup, failed-open retry, and ownership retention through final capture notifications. These tests exercise the startup control flow with simulated sources; the physical 95 Hz capture evidence below records the earlier release.
Validation of the revised startup path on 2026-11-16 passed 114 tests in the Python 3.12 / NumPy 2.4.1 / h5py 3.16 compatibility environment, plus all seven Windows deployment-tool checks. On the replacement ARM board, a separate simulated worker with an injected six-second `open()` delay completed startup in 10.539 seconds while the normal five-second controller watchdog remained enabled. All 49 accepted pulses were analyzed, persisted, and reported, and flush/stop completed without a terminal error. That native test did not initialize ADC hardware. Release `0.1.5-cp312-73cdfe3ec4d5` then passed deployment preflight and service readiness on the board. After the process computer updated its editable acquisition client to version 0.1.5 and restarted only EUV Acquisition Controller, five consecutive hardware start/flush/stop cycles all completed on their first attempt. Each created a new capture worker; start times were 4.969, 4.399, 4.398, 4.402, and 4.397 seconds. Every cycle returned to connected idle without a terminal fault, and the production spool was empty afterward. No external trigger pulses were present during these five cycles, so they validate startup and stopping without triggers rather than capture cadence or calibrated dose.

Deployment selects a runtime profile explicitly; `cp312` is the default for the replacement board:

| Profile | Board image and Python | Existing board NumPy | Bundled h5py / HDF5 | Artifacts |
| --- | --- | --- | --- | --- |
| `cp312` (default) | Ubuntu 24.04 ARMv7, CPython 3.12 | 2.4.1 | 3.16.0 / 1.10.10 | `vendor/armv7/cp312` |
| `cp310` | Ubuntu 22.04 ARMv7, CPython 3.10 | 2.2.5 | 3.11.0 / 1.10.7 | `vendor/armv7` |

The profile must match the installed board image. Deployment preserves the board's NumPy and vendor Red Pitaya Python bindings; h5py and the HDF5 runtime are installed inside the immutable release. See [runtime provenance](vendor/armv7/README.md) and the [CPython 3.12 build procedure](vendor/armv7/cp312/README.md). A profile's presence is not evidence of completed hardware acceptance.

From the repository root on Windows, select a Python 3.10 or newer build interpreter explicitly. The workstation's default `python` may be too old. For example:

```powershell
$deployPython = 'C:\Users\alpdo\AppData\Local\Python\pythoncore-3.13-64\python.exe'
.\scripts\deploy_red_pitaya.ps1 -Python $deployPython -RuntimeProfile cp312 -ValidateArtifactsOnly
.\scripts\deploy_red_pitaya.ps1 -Python $deployPython -RuntimeProfile cp312
```

`-ValidateArtifactsOnly` checks the local runtime metadata, wheel identity, required libraries, and checksums without building or contacting the board. It fails if the selected artifact set is missing or incomplete. Use `-RuntimeProfile cp310` for the older image; the original artifacts remain separate.

A normal deployment builds the application and workspace dependency wheels, verifies and uploads the selected runtime, checks the board's architecture, Python, NumPy, and vendor API before installing the release, then validates the systemd unit, HDF5 versions and compressed storage round trip, production argument wiring, and isolated worker scheduling. Preflight does not call `rp_Init` or open the ADC. After validation, the script atomically updates `/opt/euv-acquisition/current` and enables the systemd unit. It leaves a running service untouched unless restart is requested.

Confirm that no exposure or diagnostic capture is active before using the restart option. For the initial installation, or after that idle check, deploy and activate with:

```powershell
.\scripts\deploy_red_pitaya.ps1 -Python $deployPython -RuntimeProfile cp312 -RestartService -ConfirmInstrumentIdle
```

Activation checks that the service and both listeners remain ready. If activation fails, the script restores the previous release and service unit when available; an initial installation with no previous release is stopped. Read the deployment result and journal before retrying.

Each release remains under `/opt/euv-acquisition/releases/<version>-<profile>-<payload-hash>`. The hash covers the deployment payload, including dependency wheels, runtime artifacts, and service unit. For a manual rollback, select a previously validated release matching the board image, restore its service unit if needed, repoint `/opt/euv-acquisition/current`, and restart while the instrument is idle.

```bash
systemctl status euv-acquisition --no-pager
journalctl -u euv-acquisition -f
systemctl restart euv-acquisition
systemctl stop euv-acquisition
```

After activation, verify the pinned mode and bounded queues in Capture Diagnostics or through the service `status` command. The initial acceptance gate is a legacy-mode diagnostic that completes without a terminal fault and leaves every queue below capacity.

## Hardware capture modes

`legacy-single-shot` reads the established 16,384-sample acquisition ring and extracts the requested window. It remains the base unit's compatibility default. The replacement board uses an explicit `single-shot` site override, physically validated at 95 Hz on 2026-11-16 as recorded below.

`single-shot` retains trigger-by-trigger rearming but uses `rp_AcqGetDataVNP` to read only the requested window. `axi-continuous` uses the reserved AXI ring, starts acquisition once, and unlocks each completed trigger. `auto` tries AXI, then narrow single-shot, then legacy; the selected mode and fallback reason are visible in pipeline status.

Test a faster backend only while the instrument is idle. Create `/etc/systemd/system/euv-acquisition.service.d/capture-mode.conf` with one explicit mode, then reload and restart the unit:

```ini
[Service]
Environment="EUV_CAPTURE_MODE=single-shot"
```

```bash
systemctl daemon-reload
systemctl restart euv-acquisition
systemctl show euv-acquisition -p Environment --no-pager
```

Validate `single-shot` before AXI. For each candidate mode, run a diagnostic at the nominal 96 Hz cadence and require sequence continuity, accepted rate consistent with the trigger rate, zero queue overflows, bounded queue high-water marks, no terminal fault, and successful flush/stop artifact transfer. Exercise controller disconnect and service shutdown once to confirm accepted pulses remain in the spool. Do not use `axi-continuous` for an exposure until these gates pass on the physical STEMlab.

### Replacement board: NumPy hardware validation, 2026-11-16

The replacement `rp-f0fc56` now has the persistent site override
`/etc/systemd/system/euv-acquisition.service.d/capture-mode.conf` selecting
`EUV_CAPTURE_MODE=single-shot`. The physical validation below used application
release `0.1.4-cp312-b0e5b9b38a87`; switching its capture backend required no
acquisition source changes. The base service file and its release checksum
were unchanged for that validation. Future service deployments preserve the
site override unless it is explicitly removed.

The physical test used a 190 Hz chopper, giving a 95 Hz laser trigger. Session
`a85708c1-95ea-4de5-9409-b8920c29a7e4` captured 5,746 pulses over a
60.465959345-second first-to-last timestamp span: 95.012136783 Hz.
All 5,746 pulses were accepted, analyzed, persisted, and reported in 24 snapshots.
Sequence numbers were contiguous from 0 through 5,745. Timestamp intervals
ranged from 9.258 to 11.954 ms, with zero inferred missed periods and zero
ambiguous intervals using the configured 95 Hz period and 25% residual tolerance.
This is timestamp-based evidence, not a hardware pulse-counter measurement.

All retained waveforms were finite float32 arrays with 1,250 samples at 125 MS/s
and 125 pretrigger samples. Independent baseline and trapezoidal-integral
recalculation matched the stored analysis; no samples were flagged as clipped.
Physical analog pulse alignment and calibration were not established by these
format/integrity checks. The exact 100 Hz input was not tested in this run.

Average hardware read time fell from 5.392 ms in the earlier legacy run to
0.481 ms; average window copy fell from 9.788 ms to 0.051 ms. Queue high-water
marks were capture 5/32, capture IPC 4/32, persistence 2/8, and control 5/512.
There were no queue overflows, fallback, or terminal faults. A mid-run flush
completed in 0.962 seconds and stop/final transfer in 0.927 seconds. The
controller returned to idle and the production spool was empty afterward.

The earlier release's initial attempt exceeded the five-second client response
and heartbeat deadlines and was stopped before capturing pulses. After moving
diagnostic file monitoring until after worker startup, the retry started in
4.335 seconds and completed the physical validation above. The revised
[startup deadlines and heartbeat handling](#capture-startup-and-controller-updates)
address that startup limitation in the service and client; this earlier
95 Hz run does not validate those subsequent changes.

To return to the base unit's legacy mode, remove only the capture-mode drop-in, reload systemd, and restart while idle:

```bash
rm -f /etc/systemd/system/euv-acquisition.service.d/capture-mode.conf
systemctl daemon-reload
systemctl restart euv-acquisition
```

Chamber control must use the board's instrument-LAN address:

```text
EUV_ACQUISITION_HOST=10.11.13.50
EUV_ACQUISITION_CONTROL_PORT=11760
EUV_ACQUISITION_ARTIFACT_PORT=11761
```

For WAN-only administration, run the systemd commands through `ssh euvl-red-pitaya`. The existing SSH relay exposes only SSH; the capture ports are not exposed to IllinoisNet.

## Replacement board network (2026-11-16)

The replacement STEMlab 125-14 is `rp-f0fc56.local`, MAC
`00:26:32:f0:fc:56`. Its persistent wired configuration is stored in
`/etc/systemd/network/wired.network`:

- Address: `10.11.13.50/24`
- Gateway: `10.11.13.1` (process computer)
- DNS: `130.126.2.131` (campus resolver)
- DHCP: disabled; link-local addressing remains enabled for recovery

From the deployment workstation, use `ssh euvl-red-pitaya`. The existing
process-computer relay at `10.194.210.21:2222` forwards to
`10.11.13.50:22`; no NAT change was needed for the replacement. The existing
`id_ed25519_euvl_red_pitaya` public key is authorized on the board. The local
SSH alias uses `HostKeyAlias rp-f0fc56` with strict host-key checking.

Initial access used the existing `euvl-sample-stage` SSH relay and the board's
IPv6 link-local address `fe80::226:32ff:fef0:fc56%eth0` as seen from the stage
computer. Direct workstation SSH, campus DNS, outbound TCP 443, and access to
the process-computer logger on `10.11.13.1:11751` were verified after applying
the static configuration. The board was not rebooted during this setup.
The original network file is retained on the board at
`/root/euvl-network-backup-20261116/wired.network`.

The replacement runs Red Pitaya OS 3.00 build 57, Ubuntu 24.04.4, ARMv7,
Python 3.12.3, and NumPy 2.4.1. Use the `cp312` deployment profile for this
image. The network setup recorded above did not deploy or start acquisition;
the runtime build, deployment preflight, and hardware acceptance are separate
validation steps.
Release `0.1.4-cp312-b0e5b9b38a87` was deployed and enabled on this board on
2026-11-16 after native tests and a 60-second, 96 Hz simulated acquisition.
See [the cp312 validation record](vendor/armv7/cp312/README.md#validation-and-deployment-recorded-2026-11-16)
for results and the remaining physical-capture acceptance boundary.

## Long-exposure status and persistence (0.1.7)

Regular monitoring should use `status` with `{"include_snapshots": false}` when
`capabilities.compact_status` is true. This returns `session_summary`, containing
session metadata and snapshot/acknowledgement counts, instead of `session`.
The default `status`, `list_snapshots`, and lifecycle responses retain their full
recovery inventories. A summary must not be parsed as an empty capture manifest.

The spool caches immutable manifests and invalidates them on external file
replacement or deletion. Durable checkpoints still use fsync and atomic replace;
the cache advances only after the write succeeds. Encoding a checkpoint once and
writing it in one operation reduces Python overhead. Full checkpoint writes still
grow with snapshot count; this change preserves the existing recovery format.
Command logs contain inventory counts rather than copying entire inventories.

On 2026-11-17, a 95 Hz exposure showed snapshot imports growing from 267–278 ms
near startup to 1,328–1,489 ms around 16 minutes. Board acknowledgement means grew
from 32.5 to 917 ms, and status means from 9.3 to 736 ms. Local synthetic tests at
365 snapshots reduced repeated manifest reads from 2.45 to 0.0044 ms and durable
acknowledgements from 11.70 to 1.89 ms. These are desktop measurements; long-run
performance on the Red Pitaya must be checked after deployment.

## Finite multichannel waveform capture

The same acquisition service connection can perform a finite waveform capture
without photodiode integration or dose calibration. A capture selects input
channels, trigger channel or external trigger, sample rate, record length,
pretrigger time, and a timeout. `WaveformBatch` preserves each selected channel
as a separate `(shots, samples)` array with the actual time axis and timestamps.
The HDF5 artifact uses the source's floating-point precision and no compression
or waveform reduction. Individual waveforms are the default; scope averaging is
an explicit alternative described below. Probe settings and instrument timing metadata
remain attached to the samples; scope probe scaling is applied only once.

The existing Red Pitaya, Siglent, and simulator services advertise
`capabilities.finite_waveforms`. They serialize continuous and finite captures on
one control connection and require retained data to be acknowledged before
starting another capture. The chamber acquisition subsystem forwards these
commands under its existing resource claim.

For an MXO 4, or an instrument dedicated to finite measurements, run the finite
daemon with its own spool directory and a stable source ID:

```powershell
python -m euv_acquisition.waveform_service --backend mxo --source-id mxo4-lab --visa-resource "YOUR_VISA_RESOURCE" --spool "C:\euvl-data\mxo-waveform-spool" --control-port 11762 --artifact-port 11763
```

The standalone daemon defaults to ports 11762/11763. Backends are `mxo`,
`siglent`, `red-pitaya`, and `simulated`. Use one daemon per physical instrument.
For scope backends, `--visa-resource` is optional: start the daemon without it
and select the scope in the Langmuir GUI. The daemon saves the selection in
`waveform-instrument.json` inside its spool directory and restores it on restart.
Capture requires a selected instrument. Retained captures prevent selecting a
different instrument, including through a changed startup argument; recover the
retained data using the original scope first. Every scope artifact records its
actual VISA resource and instrument identity.

VISA services advertise `capabilities.visa_discovery`. The read-only
`waveform_instruments` command accepts an empty payload and returns `resources`,
`selected_resource`, `selection_supported`, and `host`. It lists VISA instrument
names on the acquisition service computer without opening instruments or issuing
identification commands. `waveform_select_instrument` accepts `{"resource": "..."}`
and returns the same fields. Discovery and selection require completed device
cleanup; selection also requires acknowledgment of retained acquisition data.
Manually entered VISA addresses remain supported when enumeration cannot find a
network instrument. Install the `[storage,visa]` extras for these services.

For a Siglent already served by `euv-acquisition-siglent`, update that service
and use its finite factory rather than launching a second VISA owner. Its passive
observer must release its control connection before another controller connects.
This shared pulse/waveform service reports its configured VISA address with
`selection_supported: false`; changing instruments requires its startup setting
so that both acquisition paths continue using the same scope.
The service cannot arbitrate separate daemons or third-party VISA clients.

The control protocol adds `waveform_start` with `capture_id`, `config`, and
`count`; `waveform_status`, `waveform_stop`, `waveform_recover`, and
`waveform_acknowledge` identify the same capture. Start is asynchronous, so Stop
and heartbeats remain responsive. `AcquisitionClient.fetch_waveform()` transfers
the retained artifact over the existing artifact port, verifies its SHA-256,
and returns a `WaveformManifest`. Acknowledge only after durable experiment-library
persistence. Repeating the same start or acknowledgement after a lost response
does not start another capture or require deleting data manually.

Cancellation, timeout, and driver errors retain complete waveforms already read.
Partial and failed artifacts remain in `finite-waveforms` until acknowledged;
restarting the service preserves their inventory. Explicit recovery retries
instrument cleanup and reconstructs a manifest if publication was interrupted.
It does not resume a sweep. The chamber's capture-intent record supplies the run
and bias association when importing a retained capture after a restart.

MXO captures require an even record length of at least 1000 samples. Scope
drivers verify the accepted sample rate and preserve the actual waveform timing.
The MXO driver uses the legacy probe-unit queries on firmware such as 2.9.2.2;
the newer channel-unit-override queries are used with the documented 2.11 command
set and later. Both paths require voltage waveforms and preserve scope-applied
probe scaling. Before arming, the driver verifies segmented mode, the requested
acquisition count, and that maximum-memory acquisition is disabled. The normal
segmented display shows the latest trace; the driver reads every retained history
record and rejects an incomplete capture while preserving its complete waveforms.
Instrument identity, configured count, and retained count are logged through the
managed worker. Query failures include the exact SCPI command and instrument
identity. Errors left queued by an earlier session are reported separately before
configuration and included in waveform metadata; new configuration errors still
fail the capture.
Binary waveform transfers disable text newline detection while reading the IEEE
block, then restore it for text queries, including after a transfer error. Raw
little-endian float64 samples are preserved; embedded newline bytes in sample
values must not end a USBTMC or VXI-11 transfer.

For MXO scope averaging, set `waveform_mode: "average"` and a positive integer
`averaging_count` in `WaveformCaptureConfig`; submit `waveform_start` with
`count: 1`. Here `count` always means output waveform records per channel, while
`averaging_count` means the number of triggered acquisitions contributing to each
record. For example, `averaging_count: 500` acquires 500 triggers on the scope and
downloads one averaged waveform per selected channel. Individual mode uses
`waveform_mode: "individual"`, `averaging_count: 1`, and `count: 500` to retain
all 500 separate waveforms. Averaging is currently implemented for MXO and the
simulator; other backends reject it before contacting the instrument. MXO average
requests currently support one output record per capture.

The MXO average path disables fast segmentation, selects average acquisition,
sets and verifies the requested count, clears the previous results and verifies
zero contributors, then starts a fresh N-single capture. It downloads the current
average once per channel without walking history. `ACQuire:AVERage?` supplies the
confirmed number of contributing acquisitions. Each artifact retains
`waveform_mode`, `averaging_count_requested`, and `averaging_counts_confirmed`
(one integer per waveform record), alongside the original capture configuration.
A successful average requires every confirmed count to equal the requested count.
On cancellation or timeout, a nonempty partial average retains its actual count;
zero or unconfirmed contributors cannot become a waveform. Average timestamps
identify the host-observed acquisition completion, not individual trigger times.
Samples remain uncompressed float64 values on MXO, but an averaged record cannot
recover its individual contributing pulses. The simulator averages independent
synthetic pulses using the same count and cancellation contract.

The Red Pitaya backend supports both inputs simultaneously, a record of at most
16384 samples, and the rates available from its 125 MHz ADC decimation factors.
Its external trigger uses the hardware threshold when that board lacks adjustable
external-trigger level support. These paths have fake-instrument and local-service
regression coverage; instrument-specific commissioning remains a hardware check.
