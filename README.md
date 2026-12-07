# audio-fanout

Play one audio stream on **any number of output devices at once**, in sync.

Send your system audio to a virtual device, and `audio-fanout` copies it to your
speakers, wired headphones, Bluetooth earbuds, HDMI display and anything else you
choose. It keeps the devices locked together over long sessions, lets you delay
the fast ones to match slow Bluetooth, and follows your system volume.

Written in Rust. Cross-platform through [cpal](https://github.com/RustAudio/cpal).
No kernel driver and no administrator rights needed.

```
 Apps ──▶ [ virtual device ] ──▶ audio-fanout ─┬─▶ Speakers
                                                ├─▶ Headphones (wired)
                                                ├─▶ Bluetooth earbuds   (+ delay)
                                                └─▶ HDMI / anything else
```

## Why

Some laptop audio suites can mirror sound to two outputs. This does it for as many
as you like, on any OS, with per-device delay and volume.

## Features

- **Interactive terminal UI** (ratatui): add and remove outputs from a live
  dropdown while audio is playing, and change each output's **volume and latency
  on demand**. The device list updates as hardware is plugged in or removed.
- **Network streaming, over [iroh](https://docs.iroh.computer).** Send the audio to
  other laptops running `audio-fanout --receive`, on the same network or across the
  internet. A receiver shows up as just another output: the same volume, delay,
  mute, live add/remove and automatic reconnection. Connections are encrypted and
  authenticated, with NAT hole punching and relay fallback, and audio travels as
  QUIC datagrams with no codec latency. See [Network streaming](#network-streaming).
- **Any number of outputs**, each on its own audio thread. One failing device
  does not stop the others.
- **Drift correction.** Every device has its own hardware clock, so naive copying
  slowly falls out of sync. Each output watches its buffer fill level and nudges
  a high-quality resampler ([rubato](https://crates.io/crates/rubato)) by a few
  parts per million, with no clicks.
- **Automatic reconnection.** An output that is switched off, unplugged or out of
  range is retried in the background and resynced when it returns. The other
  outputs never notice. Outputs that are missing at startup are simply waited for.
- **Per-output delay** to align Bluetooth (often 150 ms or more) with wired
  devices.
- **Per-output volume**, plus **system volume following** (volume keys and mute
  work on the copy).
- **Rate and channel conversion** between source and each device
  (for example 48 kHz stereo into 44.1 kHz mono).
- **Real-time safe** audio callbacks: no allocation, no locks.

## How it works

```
source stream ─▶ one ring buffer per output
                      │
                      ▼   (per output, in the device's audio callback)
        prime to delay ─▶ drift controller ─▶ rubato resampler
                      ─▶ channel remap ─▶ gain (output x system volume) ─▶ device
```

The source device's clock is the master and every output is a slave. For each
output, a small controller compares how full its ring buffer is against a target
(`delay + 20 ms`) and adjusts the resampling ratio. A device that runs 100 ppm
slow ends up with a ratio around 0.9999, which is inaudible but keeps it aligned
indefinitely. After silence or an underrun, the output re-primes so the delay is
rebuilt before audio resumes.

## Connection handling

Every output, and the source, runs under its own small supervisor thread that
connects, watches the stream and reconnects it.

```
find device ─▶ configure ─▶ start stream ─▶ watch ──(error / device gone)──┐
     ▲                                                                      │
     └──────────── retry with backoff (0.5 s, 1 s, 2 s ... max 5 s) ◀───────┘
```

- **Detection.** A stream error from the OS marks the connection dead. As a
  backstop, every 2 seconds the supervisor also checks that the device still
  appears in the OS device list.
- **Resync, not restart.** Each output owns its buffer, and the source is the
  shared timeline. When a device returns, only that output is rebuilt: its stream
  is reopened, stale audio is flushed, the drift controller is reset and the
  output waits until its delay is buffered again from *live* audio. Delays
  therefore line up with the other outputs without touching them.
- **New format on return.** The device may come back with a different sample rate
  or channel count (Bluetooth often does this when the codec changes). The
  resampler and channel mapping are rebuilt for the new format automatically.
- **Source loss.** If the source drops, the outputs play silence and re-prime
  together when it returns. The source must exist at startup, and it must come
  back in the same format, otherwise you get a clear message asking for a
  restart (the buffers are sized for the original format).
- **Quiet logs.** State changes are printed once (`connected`, `lost`,
  `reconnected`), not on every retry.

If a Bluetooth device renegotiates its codec on reconnect, its latency can change.
The resync is correct, but you may need to re-tune that device's `:delay`.

## Network streaming

One laptop is the **broadcaster**: it captures the audio and runs the TUI. Other
laptops are **receivers**: each plays the stream on its own speakers. In the
broadcaster's table a receiver is simply another output row.

```
 broadcaster                       iroh (QUIC, encrypted)            receiver
 apps -> virtual device -> audio-fanout  ======================>  audio-fanout --receive -> speakers
                          \-> local outputs      direct, or via a relay
```

The transport is [iroh](https://docs.iroh.computer). It gives this project, without
any code of its own: encryption and authentication of every connection (peers are
identified by public keys), **NAT hole punching** so two laptops behind different
routers can connect directly, a **relay** as fallback when a direct path is
impossible, and address lookup (mDNS on the local network, DNS across the internet).

### Quick start

On each receiving laptop:

```sh
audio-fanout --receive                  # plays on the default output device
audio-fanout --receive --device "Headphones" --name "Kitchen"
```

It prints its **endpoint ID** and a **ticket**:

```
Receiver "Kitchen" is ready.
  endpoint ID : 4e9e9d0bbf20ce1b05eba08d5ab4de80...
  ticket      : endpointabhj5hilx4qm4gyf5oqi2wvu32aj7a6unduv5teh7ut5hkfykxh6u...
```

On the broadcaster:

- **Same network:** press `a`. Receivers announce themselves over mDNS and appear in
  the dropdown (and disappear when they stop).
- **Any network:** press `n` and paste the receiver's **ticket** (or start with
  `--send <ticket>`). The ticket carries the receiver's identity, relay and
  addresses, so this works across the internet.

```sh
audio-fanout --source "CABLE Output" --send <ticket>,120,50     # delay 120 ms, volume 50%
```

### Controls work as for any output

Volume, mute and delay are set in the broadcaster's TUI and sent to the receiver the
moment they change (and repeated four times a second, so a lost packet is harmless).
The receiver applies them with the same pipeline as a local device, including the
smooth volume ramps and the live delay behavior. The receiver's own system volume
is applied on top (`--no-follow-volume` to disable). A receiver the broadcaster
cannot reach is shown as waiting or lost and is retried automatically; when it
returns, only that output resyncs.

The receiver row also shows the **link**: whether it runs `● direct` or `● relay`,
the round-trip time, packet loss, and the receiver's own buffer fill. `◐ no output`
means the link is fine but the receiver has no working output device.

### Security

- Every connection is **encrypted**, and each side is identified by an ed25519 key.
  Identities are generated on first run and stored per role (`broadcaster.key`,
  `receiver.key`) in `%APPDATA%\audio-fanout` or `~/.config/audio-fanout`. Treat
  those files like SSH keys. `audio-fanout --id` prints both IDs.
- A receiver is **open by default**: any broadcaster that can reach it may stream to
  it, and it says so when it starts. Restrict it with the broadcaster's ID, shown in
  the headless log and by `--id`:

  ```sh
  audio-fanout --receive --allow <broadcaster ID> --allow <another ID>
  ```
- A receiver serves one broadcaster at a time. The same identity reconnecting takes
  over its own session; any other is told the receiver is busy.
- Anyone who holds a receiver's ticket can try to connect to it. As with any peer-to-peer
  tool, the peers on the other end can learn your IP address, which is how direct
  connections work.

### Direct or relay

About nine in ten networks allow iroh to hole-punch a direct connection; on the
rest, traffic goes through a relay server. By default that means n0's public
relays, which iroh documents as **rate-limited and for development and testing**
(no uptime or performance guarantees). Audio is about 3.1 Mbit/s per receiver, so for
anything you depend on across networks, run your own relay and pass it to both sides:

```sh
audio-fanout --receive --relay-url https://relay.example.com
audio-fanout --source ... --relay-url https://relay.example.com
```

The TUI marks a relayed connection `● relay` in yellow, because it adds latency and
can be throttled. `--lan-only` turns off the relay and all internet lookups, so
nothing leaves your network (and receivers are then found by mDNS or by ticket
only on that network).

### How it stays low-latency

- **QUIC datagrams, not streams.** A lost packet becomes a few milliseconds of
  silence instead of stalling the stream behind a retransmission. The handshake alone
  uses a reliable stream.
- **No codec.** Audio goes out as raw 32-bit float PCM (about 3.1 Mbit/s per receiver
  for 48 kHz stereo), so there is no compression delay.
- **Small, paced packets** of 2.5 ms of audio that fit one datagram. They are sent at
  their playback duration instead of in bursts at the source device's callback period.
- **Reordering and loss concealment that keep time.** QUIC datagrams are unordered, so
  the receiver gives a missing sequence number 20 ms to arrive before calling it lost.
  A real lost packet is then replaced by silence of the same length, so everything
  after it stays on its slot and the delay does not drift.
- **Drift correction on the receiver.** Its device clock differs from the
  broadcaster's, so the receiver runs the same buffer-level controller and resampler
  as a local output.
- **Jitter cushion.** The receiver buffers `--jitter-ms` (default 30 ms) to absorb
  network jitter, plus whatever delay you set. Lower it on wired networks, raise it
  on busy Wi-Fi.

Rough expectation from the design (not a measurement): capture period (~10 ms) +
network (a few ms) + jitter cushion (30 ms by default) + the receiver's device
buffer (~10 ms) gives roughly 50 ms end to end on a direct path; a relay adds its
own round trip on top. As with Bluetooth, use the delay controls to line the
receivers up with each other and with local speakers by ear.

### Protocol

Messages are small binary packets (`src/proto.rs`) inside the iroh connection: a
`HELLO`/`ACK` handshake on a reliable stream, then `AUDIO`, `STATE` (delay, volume,
mute and a timestamp, which doubles as a ping) and `PONG` (echoed timestamp plus
receiver statistics) as datagrams. ALPN: `audio-fanout/1`.

### Network limits

- Wi-Fi works but is the weak link: prefer 5 GHz, avoid congested channels, and turn
  off Wi-Fi power saving.
- mDNS discovery needs multicast, which some networks block (guest Wi-Fi, client
  isolation); paste the ticket instead.
- The first connection across the internet can take a few seconds (finding the peer,
  hole punching) before audio starts.
- After a network change, both peers allow 5 seconds for iroh to migrate the existing
  connection before rebuilding the session. Audio can resume without a new handshake
  when the network returns within that window; a genuinely closed connection is retried
  immediately.
- One broadcaster per receiver, and one output device per receiver.
- Receivers are not synchronized to a shared clock: alignment between them is by ear.

## Setup

The source is always an **input device**, because that is the one thing every OS
and cpal can capture uniformly. You make one by installing a virtual audio device,
then setting it as your system's default **output**.

| OS | Install | Source (`--source`) | Set as default output |
|---|---|---|---|
| Windows | [VB-Cable](https://vb-audio.com/Cable/) | `CABLE Output` | `CABLE Input` |
| macOS | [BlackHole](https://github.com/ExistentialAudio/BlackHole) | `BlackHole 2ch` | `BlackHole 2ch` |
| Linux | a PulseAudio/PipeWire null sink (below) | its monitor source | the null sink |

On Windows you can also pass a plain output device name as `--source` to capture
it by WASAPI loopback, which is handy for a quick test without installing
anything.

Do not use a Multi-Output device as the default output on macOS: macOS cannot
change the volume of a Multi-Output device.

### Linux null sink (experimental)

```sh
pactl load-module module-null-sink sink_name=fanout sink.properties=device.description=Fanout
# set "Fanout" as the default output in your sound settings, then:
PULSE_SOURCE=fanout.monitor cargo run --release -- --source pulse --out ...
```

How cpal exposes monitor sources differs between systems. Run `--list` to see what
you get, and adjust.

## Install and build

```sh
cargo build --release
```

- **Linux:** needs the ALSA headers (`sudo apt install libasound2-dev`) and
  `pactl` at runtime for volume following (`pulseaudio-utils`, or PipeWire's
  PulseAudio layer).
- **macOS:** nothing extra. Volume following uses the built-in `osascript`.
- **Windows:** nothing extra.

## Usage

### Terminal UI (default)

```sh
audio-fanout                             # pick the source on screen
audio-fanout --source "CABLE Output"     # skip the source screen
audio-fanout --source "CABLE Output" --out "Speakers:180" --out "Earbuds:0:50"   # preload outputs
```

```
┌ audio-fanout ──────────────────────────────────────────────────────────────┐
│ Source: CABLE Output (VB-Audio Virtual Cable) (48000 Hz, 2 ch) ●           │
│     system volume: following (x72%)                                        │
├ Outputs ───────────────────────────────────────────────────────────────────┤
│ Status    Output                       Volume          Delay     Buffer    │
│ ● live    Speakers (Realtek(R) Audio)  ████████░░  80% +180 ms  38/200 ms  │
│ ● live    Headphones (OnePlus Bullets) █████░░░░░  50%   +0 ms   35/40 ms   │
│ ◌ waiting Headphones (Airdopes Alpha)  █████░░░░░  50%  +20 ms   -          │
├ Log ───────────────────────────────────────────────────────────────────────┤
│ [00:00:03] [Speakers (Realtek(R) Audio)] connected: ... (48000 Hz, 2 ch)   │
└────────────────────────────────────────────────────────────────────────────┘
```

| Key | Action |
|---|---|
| `↑` `↓` (or `k` `j`) | Select an output |
| `←` `→` (or `h` `l`) | Volume down / up by 5% |
| `-` `+` | Volume down / up by 1% |
| `[` `]` | Delay down / up by 10 ms |
| `{` `}` | Delay down / up by 50 ms |
| `m` | Mute / unmute the selected output |
| `a` | Add an output: opens a dropdown of the devices and network receivers present right now |
| `n` | Add a network receiver by pasting its ticket or endpoint ID |
| `d` or `Del` | Remove the selected output |
| `f` | Follow / stop following the system volume |
| `q` or `Ctrl-C` | Quit |

**Adding and removing outputs live.** Press `a` for a dropdown of output devices.
The list refreshes every second, so a device you plug in or switch on appears
while the dropdown is open, and one that disappears vanishes from it. The
highlight stays on the device you chose even when the list changes around it.
Devices already in the group are hidden, and so is any device that would feed
back into the source (such as `CABLE Input` when the source is `CABLE Output`).
Nothing restarts when you add or remove an output; the others keep playing.

**Changing volume and delay live.** Changes apply immediately while you listen.
Volume and mute ramp smoothly. Increasing a delay causes a short silence on that
output equal to the change (it has to buffer more audio), and decreasing it skips
the surplus audio with a quick fade-in. The delay maximum is 1500 ms.
Outputs added from the UI start at 50% volume, so new earbuds don't start at full
blast.

If you give no `--source`, the first screen lists input devices (and, on Windows,
output devices that can be captured by loopback) so you can pick one.

### Headless / scripting

```sh
audio-fanout --no-tui --source "<source>" --out "<name>[:delay_ms[:volume_percent]]" [--out ...]
```

Logs go to stdout and Enter quits. This uses the same engine as the TUI.

| Option | Meaning |
|---|---|
| `--list` | Print input devices (sources) and output devices |
| `--source NAME` | The device audio is copied from |
| `--out NAME[:DELAY[:VOL]]` | An output. `DELAY` in milliseconds, `VOL` in percent. Repeat for each output |
| `--no-follow-volume` | Start without following the system volume |
| `--no-tui` | Run without the terminal UI |
| `--send TICKET_OR_ID[,DELAY[,VOL]]` | Stream to a network receiver. Repeat for each one |
| `--receive` | Run as a network receiver (with `--device`, `--jitter-ms`, `--name`, `--allow`) |
| `--allow ID` | (receiver) Only accept this broadcaster. Repeat for several |
| `--lan-only` | No relay, no internet lookups: this network only |
| `--relay-url URL` | Use your own iroh relay instead of the public ones |
| `--no-network` | Switch network features off (no iroh endpoint is started) |
| `--id` | Print this machine's broadcaster and receiver endpoint IDs |

Names are case-insensitive substrings of what `--list` prints.

Example (Windows):

```sh
audio-fanout --no-tui --source "CABLE Output" \
  --out "Realtek:180" \
  --out "Headphones:0:50" \
  --out "Earbuds:20:50"
```

### Aligning the delays

A delay can only add latency, so the slowest device gets `:0` and every other
device is delayed to match it. In the TUI you can adjust the delays with `[` `]`
while listening, which is the easiest way to line them up.

1. Play something with sharp clicks (a metronome video works well) with all
   outputs at `:0`.
2. Compare two devices at a time. Raise the delay of whichever is earlier in
   20 ms steps until the echo disappears.
3. Bluetooth usually trails wired devices by 150-250 ms, so start there.
4. Write the values down. They stay valid for that device and codec.

Windows cannot see the radio and codec delay of Bluetooth devices, so there is no
reliable way to measure it automatically. Tune it by ear.

## Volume

"System volume" means the volume of your OS **default output device**, which is
what your volume keys and tray slider control. A background thread reads it four
times a second and scales every output by it, on top of each output's own
`:volume`.

| OS | How it is read |
|---|---|
| Windows | Endpoint volume API (exact dB attenuation) |
| Linux | `pactl` (percent, cubic curve as PulseAudio uses) |
| macOS | `osascript` (approximate curve) |

Caveats:

- On macOS, virtual devices may not expose a volume control. If
  `osascript -e 'output volume of (get volume settings)'` prints `missing value`
  while your virtual device is the default, following has nothing to read and the
  copy stays at full level. Use the per-output `:volume` instead.
- If the result is much quieter than expected, your virtual device may already
  apply the volume itself. Run with `--no-follow-volume` and compare.
- Each device's own OS volume still applies on top, so keep wired speakers at
  100% in the OS and control loudness with the system volume.

## Limitations

- Requires `f32` sample format. Common backends offer it. A raw ALSA hardware
  device that only offers integers is rejected with a message.
- The source must be present at startup, and must return with the same format
  after a drop. Outputs have no such limits.
- Disconnects are noticed by stream errors plus a 2-second device-list check, not
  by OS hot-plug notifications, so detection can take up to a couple of seconds.
- Downmix and upmix are simple (average to mono, duplicate to stereo, extra
  channels silent), not full surround handling.
- Never choose the virtual device's own playback side as an output, or you create
  a feedback loop. The TUI hides the obvious cases (the two halves of a virtual
  cable, or a device that is both input and output), but the check goes by name,
  so it cannot catch every setup.
- The source cannot be changed while running; restart to use another one.
- Settings (outputs, delays, volumes) are not saved between runs yet.
- On Linux, ALSA sometimes prints diagnostics straight to the terminal, which can
  garble the TUI. Run it as `audio-fanout 2>/dev/null` if you see that.
- You may not be allowed to redistribute VB-Cable or BlackHole with your own
  software. Check their licenses before you ship an installer.

## Status

The drift controller, delay, rate and channel conversion, volume ramping and the
reconnect state machine (device absent at startup, unplugged, plugged back in,
prompt shutdown) are covered by unit tests (`cargo test`) that run without any
audio hardware, and the volume parsers are tested for Linux and macOS output
formats. The TUI's key handling and drawing are tested without a terminal (a fake engine
and ratatui's test backend), including the live dropdown following a device by
name as the list changes. Live delay and volume changes are covered by audio
tests. Network streaming is tested end to end over real iroh endpoints talking over
loopback (handshake, audio, every control, statistics, ticket parsing, direct-path
reporting, disconnect and reconnect, a silent or dead peer, a second broadcaster, the
allow-list, foreign and malformed packets), and the protocol decoder is fuzzed to never
panic. That setup has no NAT, relay or DNS in the path, so hole punching, relay fallback
and cross-network lookup rely on iroh itself and have not been exercised here. mDNS
discovery has an opt-in test (`cargo test -- --ignored mdns`) because it needs real
multicast. Network streaming has not yet been tried between two machines or over Wi-Fi.
Reconnection and the TUI have not yet been exercised against real devices. The code
type-checks for Windows (GNU toolchain; the MSVC target needs Microsoft's tools).

Windows is the primary development platform. macOS and Linux paths are written
but have not yet been confirmed on real hardware. Reports and fixes are welcome.

## Testing

```sh
cargo test --release
```

## Roadmap

- Use OS hot-plug notifications for instant detection instead of polling
- Let the source change format on reconnect
- Save outputs, delays and volumes in a config file
- Remember outputs, delays and volumes between runs
- Network: a shared clock for automatic alignment between receivers, an optional codec
  for slow or relayed links, one stream fanned out to many receivers, and showing a
  receiver's own device list so the broadcaster can pick which device it plays on
- Terminal master-volume keys for platforms without a system volume to follow
- Move to cpal 0.18 (the API changed from the 0.15 used here)
- A custom macOS virtual device with volume control, if existing ones fall short

## License

Choose a license for the project (for example MIT or Apache-2.0) and add a
`LICENSE` file.
