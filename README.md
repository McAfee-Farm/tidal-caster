# tidal-caster

A TIDAL Connect receiver for [Snapcast](https://github.com/badaix/snapcast). It shows up
in the TIDAL app as a device to cast to, and plays what the app sends into a snapserver
TCP source, so the music can be heard in every Snapcast room.

One static binary in a container image of about 7 MB. No sound card, Avahi, D-Bus or
FFmpeg is involved.

> [!IMPORTANT]
> The receiver needs a TIDAL Connect **device certificate** (with its private key) and the
> **client id** that belongs to it. Neither is part of this project. You have to supply
> your own.

## Running it

Declare a source in `snapserver.conf`:

```
source = tcp://127.0.0.1:4955?name=Tidal&mode=server&sampleformat=44100:16:2
```

Then run the receiver on the same host, for example with Compose:

```yaml
services:
  tidal:
    image: ghcr.io/mcafee-farm/tidal-caster:0.2
    restart: unless-stopped
    network_mode: host   # mDNS, and the port the app connects to
    user: "1000:1000"    # must be able to read the certificate
    read_only: true
    cap_drop: [ALL]
    command:
      - --friendly-name=Living room
      - --snapcast-sink=127.0.0.1:4955
      - --tc-certificate-path=/run/tidal/device.pem
      - --clientid=${TIDAL_CLIENT_ID}
    volumes:
      - ./device.pem:/run/tidal/device.pem:ro
      - ./machine-id:/etc/machine-id:ro
```

`machine-id` is any stable line of text, for instance from
`tr -d - < /proc/sys/kernel/random/uuid > machine-id`. The id the app remembers the device
by is derived from it, so keep the file.

| Option | |
|---|---|
| `--snapcast-sink <host:port>` | The snapserver TCP source to play into. Required. |
| `--tc-certificate-path <file>` | Device certificate and private key, one PEM file. Required. |
| `--clientid <id>` | The client id that belongs to the certificate. Required. |
| `--friendly-name <name>` | Name in the app's device list. |
| `--model-name <name>` | Model name; also the start of the mDNS instance name. |
| `--websocket-port <port>` | Port the app connects to. Default 2019. |
| `--advertise-address <ip>` | Address to announce over mDNS; repeatable. Default: every address of every interface, which on a host with container bridges includes some a phone cannot reach. |
| `--machine-id-path <file>` | Default `/etc/machine-id`. |
| `--additional-seed <text>` | Mixed into the device id; a different value is a different device to the app. |
| `--log-level <level>` | `trace`, `debug`, `info` (default), `warn` or `error`. Tokens are never logged. |

The app must be able to reach the host on TCP 2019 and see its mDNS announcements
(UDP 5353).

## How it behaves

- **Connected to the snapserver only while playing.** The connection opens on play and
  closes on pause or stop. That is how the snapserver knows the source is idle, and how a
  `meta` stream falls through to its next source.
- **Between tracks the connection stays open** and silent, for up to three seconds, so
  that a `meta` stream does not switch away and back at every track change.
- **44100 Hz, 16-bit stereo only.** FLAC and AAC-LC are decoded. Anything else (hi-res,
  HE-AAC, video) is skipped.
- **Paced by the receiver.** A socket does not pull audio at the playback rate the way a
  sound card does, so audio is sent 20 ms at a time against the monotonic clock.
- **Survives the snapserver restarting.** Audio is discarded at the playback rate while it
  is away, so the position in the app stays right, and the connection is retried every 5 s.
- **Volume is left to Snapcast.** The app's volume slider is accepted and does nothing.

## Open issues

- **No gapless playback.** The next track is looked up when the current one ends, which
  leaves a pause of about half a second.
- **Queues kept on the phone** (`loadLocalQueue`) are refused. The app has only been seen
  to use queues kept at TIDAL.
- **x86-64 images only.**

## Building

```sh
podman build -t tidal-caster .        # or docker build; runs the tests
```

With a Rust toolchain: `cargo test`, `cargo build --release`.

```
src/main.rs       options, TLS WebSocket server, wiring
src/control.rs    session, queue and playback state; no I/O, driven by events
src/queue.rs      the window onto the queue at TIDAL's queue server
src/tidal.rs      token exchange and track lookup
src/player.rs     decoding, buffering and pacing
src/source.rs     the stream on the CDN as a seekable reader
src/sink.rs       the connection to the snapserver
src/mdns.rs       discovery
```

Images are built by GitHub Actions: `main` is published as `:main`, and a tag `v1.2.3` as
`:1.2.3`, `:1.2` and `:latest`.

## Acknowledgements

The session, queue and playback behaviour follows
[tidal-connect-ng](https://github.com/resurekto/tidal-connect-ng), an open implementation
of the receiver in C++ that the TIDAL app is known to work with. This project is not
affiliated with or endorsed by TIDAL.

## Licence

[MIT](LICENSE)
