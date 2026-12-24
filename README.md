# Canopy

**One Minecraft world, run across several servers.**

Canopy divides a world between backend servers along boundaries called seams. Players walk, ride and fly across a
seam with no loading screen, keeping their inventory, effects and movement, and they see the terrain on the far side
before they reach it. A Canopy gateway admits players, moves them between backends, and can carry chat, private
messages and bans across the whole network.

> **Canopy is in beta.** Run it on a network you can reset, and back up your worlds before you upgrade.

## Features

- **Seamless crossings.** Players keep their inventory, health, effects, game mode, flight and movement when they
  cross between backends.
- **Guided setup.** `tools/onboard` configures a network on a single screen, creates its certificates, pre-generates
  the world, and writes a ready-to-install folder for each server.
- **Bring your own world.** An existing world, such as a map pre-generated with Chunky, can become the network's
  world. Its chunks are kept as they are.
- **Day-to-day management.** `tools/canopyctl manage` shows every server with its state and log, and starts, stops,
  installs and uninstalls them.
- **Secure by default.** Releases are signed, every server has its own certificate, and servers check their host's
  protection before they start.

## Requirements

| | |
| --- | --- |
| **Servers** | 64-bit Linux with systemd and Java 21 (tested on Ubuntu 24.04 LTS) |
| **Database** | MariaDB (tested with 10.11 and 13.1) |
| **Players** | Minecraft Java Edition 1.21.11 |

macOS and Windows are not supported in this release.

## Getting started

1. Download `canopy-VERSION.tar.gz` from the [releases page](https://github.com/FolksyPizza/Canopy/releases) and
   extract it.
2. Check the files with `sha256sum -c SHA256SUMS`.
3. Run `tools/onboard` and follow the setup screen.

[GETTING-STARTED.md](GETTING-STARTED.md) covers requirements, installation and day-to-day operation in full.

## What's in a release

| File | Contents |
| --- | --- |
| `canopy-backend-VERSION.jar` | The Canopy plugin for each backend |
| `canopy-gateway-VERSION.jar` | The gateway players connect to |
| `canopy-trust-VERSION.jar` | The tool that issues and checks the network's certificates |
| `engine.jar`, `engine-source.tar.gz` | The server engine (Paper with Canopy's patches, GPLv3) and its source |
| `tools/` | `onboard`, `canopyctl` and the scripts that set up and maintain a network |
| `GETTING-STARTED.md` | The setup and operations guide |
| `USER-LICENSE.md`, `THIRD-PARTY-NOTICES.md`, `licenses/` | The Canopy User License, and the licenses of the included open source software |
| `SHA256SUMS`, `release.manifest` | The file hashes and the publisher's signature |

## Support

Report problems at [GitHub Issues](https://github.com/FolksyPizza/Canopy/issues). Include the error code (such as
`CNP-7029`) and, if you can, a report saved with `canopyctl report`, which removes addresses, names and secrets.

## License

Canopy is proprietary software, licensed free of charge under the [Canopy User License](USER-LICENSE.md), including
for networks that earn revenue. Redistribution, modification and reverse engineering are not permitted.

The server engine is licensed under the GNU General Public License, version 3, and its source code is included with
each release. The open source components included in Canopy, and their licenses, are listed in
[THIRD-PARTY-NOTICES.md](THIRD-PARTY-NOTICES.md).

Canopy is not an official Minecraft product and is not approved by or associated with Mojang or Microsoft.
