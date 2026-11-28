# Signal K Plugin for Starlink

Reads statistics from the Starlink dish and publishes them to Signal K: link status, latency, throughput, packet loss, outages with their cause, obstruction, power draw, uptime and dish alerts. It raises notifications when the dish is offline for a while, when it reboots, and when it reports a hardware alert.

Fork of [itemir/signalk-starlink](https://github.com/itemir/signalk-starlink) (v1.1.0 + the unreleased offline notification). What changed in 2.0:

* **No dependencies.** The dish is read over gRPC-web (plain HTTP, port 9201) with a small built-in protobuf decoder. The bundled `.proto` files and `@grpc/*` packages are gone, so new dish firmware fields can't break loading; unknown alerts and outage causes are reported by number.
* **History.** Packet loss, latency median/95th percentile, power draw and the dish's outage list are read from its history buffer (the dish only keeps ~15 minutes of samples and ~12 hours of outages, so this is the only way to record them).
* **Reboot detection** (uptime reset, also across Signal K restarts) and **hardware alert** notifications.
* **Quieter offline notification**: only for outages lasting at least `outageNotifySeconds` (default 30 s). Sub-second dropouts at satellite handoffs are normal.
* **Starlink as GPS is off by default** (it would compete with the vessel's own GPS).

## Paths

Under `network.providers.starlink`:

| Path | Unit | Notes |
|---|---|---|
| `status` | | `online`, `offline`, or `unreachable` (dish not answering) |
| `uptime` | s | |
| `lastBoot` | ISO time | changes when the dish reboots |
| `latency` | ms | current PoP ping latency |
| `latencyMedian`, `latencyP95` | ms | over the last history interval |
| `pingDropRate` | ratio | mean packet loss over the last history interval |
| `downlink_throughput`, `uplink_throughput` | bit/s | current usage, not capacity |
| `power` | W | mean dish power draw over the last history interval |
| `outages.count`, `outages.seconds` | | outages in the last history interval |
| `lastOutage.cause`, `.start`, `.duration` | | newest outage (s) |
| `outage.cause`, `.start`, `.duration` | | the current outage, while offline |
| `obstruction.currentlyObstructed`, `obstruction.fraction`, `obstruction.last24hSeconds` | | |
| `alerts` | | array of active alert names, e.g. `installPending`, `thermalThrottle` |
| `hardware`, `software` | | |

`latency`, `downlink_throughput`/`uplink_throughput` and `status` keep their 1.x names, so plugins that read them (such as [signalk-internet](https://github.com/meri-imperiumi/signalk-internet)) keep working.

## Notifications

* `notifications.network.providers.starlink.state`: offline for at least `outageNotifySeconds`.
* `notifications.network.providers.starlink.reboot`: the dish rebooted (`alert`, clears after 15 minutes).
* `notifications.network.providers.starlink.alerts`: motors stuck, thermal throttle/shutdown, mast not vertical, slow ethernet, unexpected location, power supply thermal throttle.

## GPS and stow

Starlink can act as a backup GPS. Enable it in the Starlink app (`Advanced -> Debug Data -> Allow access on local network`) and turn on *Use Starlink as a GPS source*. *Stow Dishy while moving* stows the dish after ~10 minutes of movement and unstows it when stationary (only if this plugin stowed it).

## Development

```
npm test
```

Starlink proto field numbers originally came from Elias Wilken's [starlink-rs](https://github.com/ewilken/starlink-rs), via the original plugin.
