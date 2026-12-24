# Getting started with Canopy

This guide covers setting up a Canopy network, installing it on your servers and keeping it running.

> **Canopy 0.3.0 is a beta.** Run it on a network you can reset, and back up your worlds before you upgrade.

## Contents

1. [How a network fits together](#how-a-network-fits-together)
2. [Requirements](#requirements)
3. [Step 1: Verify the download](#step-1-verify-the-download)
4. [Step 2: Create the network](#step-2-create-the-network)
5. [Step 3: Install the network](#step-3-install-the-network)
6. [Running the network](#running-the-network)
7. [Updating Canopy](#updating-canopy)
8. [Renewing certificates](#renewing-certificates)
9. [Uninstalling](#uninstalling)
10. [Setting up without onboarding](#setting-up-without-onboarding)
11. [Getting help](#getting-help)
12. [Known issues](#known-issues)

## How a network fits together

A Canopy network runs one Minecraft world across several servers:

- **Backends** each simulate one part of the world. The world is divided into bands from west to east, and the line
  between two neighbouring backends is called a **seam**. Players cross a seam without a loading screen.
- **The gateway** is the server players connect to. It checks their accounts and moves them between backends. It can
  also carry chat, private messages, and bans and mutes across the network.
- **The database** (MariaDB) holds the state the servers share: player sessions, which backend owns each part of
  the world, player reports, and network bans and mutes. Every server must be able to reach it over a private
  network.
- **The network folder** is created on the machine you set up from. It holds the network's keys and settings, and a
  ready-to-install folder for each server.

A small network can run entirely on one machine. A larger one gives each backend and each gateway its own host.

## Requirements

### Supported platforms

Canopy runs on 64-bit Linux with systemd, and is tested on Ubuntu 24.04 LTS. Debian and Ubuntu also get automatic
database and host setup. macOS and Windows are not supported in this release; to set up from one of them, use a Linux
machine or virtual machine.

### Software

| Where | What it needs |
| --- | --- |
| Every server host | Java 21 (Eclipse Temurin or another OpenJDK build) |
| The database host | MariaDB, tested with 10.11 and 13.1. Onboarding can install it for you. |
| The machine you set up from | Java 21, Python 3.10 or newer, bubblewrap, and at least 10 GiB of free disk space |
| Players | Minecraft Java Edition 1.21.11 |

On Ubuntu 24.04, this installs everything the server hosts and the setup machine need:

```sh
sudo apt install openjdk-21-jre-headless python3 bubblewrap
```

For a database on the same machine, add `sudo apt install mariadb-server`, or let onboarding install it.

### Why bubblewrap is needed

Onboarding pre-generates the world by running the server engine on the setup machine. The engine, and any data packs
it loads, are third-party code, and the setup machine holds the network's keys. bubblewrap runs the generator in a
sandbox: it can see the system read-only and write only to its own folder, and it cannot see your home directory,
the network folder or the network. The engine gets network access for one step at the start, to download the vanilla
server it patches.

Ubuntu 23.10 and later block this kind of sandbox until an AppArmor profile allows it. The release includes one:

```sh
sudo install -m 644 tools/deploy/canopy-bwrap.apparmor /etc/apparmor.d/canopy-bwrap
sudo apparmor_parser -r /etc/apparmor.d/canopy-bwrap
```

Onboarding checks the sandbox before anything else and tells you if the profile is needed. If you cannot use
bubblewrap, `canopyctl generate --no-sandbox` runs the generator with your own account's access instead.

### Host security

Every server checks its host before it starts, and refuses to run unless the host has:

- a synchronized clock (chrony or systemd-timesyncd);
- automatic security updates;
- a default-deny firewall that keeps the servers' internal ports private;
- SSH with password and root login turned off, or no SSH server.

On Debian and Ubuntu, `canopyctl prepare-host` (or "Prepare this machine" in onboarding) sets up the first three.
SSH is left to you, because changing it remotely can lock you out.

## Step 1: Verify the download

Extract the release, then check its files from the release folder:

```sh
sha256sum -c SHA256SUMS
```

Compare `SHA256SUMS` with the hashes on the release page. The release is also signed: when you record it in a
network (Step 2 does this for you), `canopyctl` checks the signature against the publisher's key and refuses a
release that has been changed.

## Step 2: Create the network

Run the guided setup from the release folder:

```sh
tools/onboard
```

Onboarding works through these stages:

1. **Terms.** It shows the Canopy User License and the Minecraft EULA. Your acceptance covers every server of the
   network.
2. **Settings.** One screen shows every setting in five sections (Network, Servers, Features, World and Review), each
   with a short explanation and a suggested value.
   - **Database:** a new MariaDB on this machine (installed if missing), an existing MariaDB server (onboarding
     creates the database there, signing in once as its administrator), or only the SQL, to run yourself.
   - **Seams** are spread evenly, or placed by hand.
   - **Features:** network chat, private messages, and network bans and mutes start on.
   - **World:** a new world, or one you already have (see below).
3. **Build.** Nothing is created until you confirm on the Review section. Onboarding then creates the network folder
   (by default `~/canopy-networks/NAME`) with its keys and one folder per server, and generates the world.

To try Canopy on a single machine, use `tools/onboard --single-host`. For a terminal that cannot show the setup
screen, `tools/onboard --plain` asks the same questions one at a time.

> **Keep the network folder private.** It holds the network's keys, and anyone with them can run servers as part of
> your network.

### Using an existing world

A world you already have, such as a map pre-generated with Chunky, can become the network's world. Stop its server,
choose "an existing world" in the World section, and give its folder (the one that contains `level.dat`).

- The original folder is never changed. Onboarding works on a copy.
- Every existing chunk is kept as it is. Only the missing area up to the world's edge is generated, with the world's
  own seed, and the world border is set at the edge of the existing terrain.
- Worlds from Minecraft 1.18 or later can be imported. Older formats are upgraded to 1.21.11 along the way.

Only the terrain comes over: blocks, block entities such as chests and signs, mobs and points of interest. Player
data (inventories, ender chests, positions), the world's other saved data (filled map pictures, scoreboards), the
Nether and the End are not imported, so players start fresh in a new Nether and End. A world that uses data packs is
imported only once you agree to leave them out, because this release cannot bring them to the backends.

`canopyctl import-world FOLDER --check` shows what an import would keep and generate, without changing anything.
Keep the original folder: once players have played on the network, its world is split between the backends and does
not go back to a single server by itself.

### More backends

Each backend owns the band between its seams, and every pair of neighbours needs a seam between them. A backend's two
seams must be far enough apart for both of their strips; `canopyctl` tells you if they are not. Two, three and four
backends in a row are tested. More, up to 16 in onboarding, work the same way but are experimental.

## Step 3: Install the network

1. **Database.** Skip this if onboarding created it. Otherwise, from the network folder, run
   `canopyctl database setup`, which signs in to the database server as an administrator (`--admin USER` names the
   account, and `--install` installs MariaDB on this machine first). You can also run `database/bootstrap.sql`
   yourself as a MariaDB administrator. Then run `canopyctl doctor`, which also checks that every server can sign in
   to the database.
2. **Copy each server's folder to its host.** Copy only `nodes/NAME/` for the servers on that host, never the whole
   network folder. In the copied folder, `sudo ./install.sh` shows each step, and `sudo ./install.sh --apply` makes
   the changes.
3. **Start the servers,** backends first, then the gateway:

   ```sh
   sudo systemctl enable --now canopy-backend@alpha
   sudo systemctl enable --now canopy-gateway
   ```

4. **Check the network** with `canopyctl status` from the network folder.

Players join through the gateway's public address on port 25565.

On a single machine, `canopyctl manage` does steps 2 to 4 from one screen (see below).

## Running the network

### The management screen

`canopyctl manage`, run from the network folder, lists the database and every server on the machine with its state.

| Key | Action |
| --- | --- |
| `i` | Install the selected server |
| `s`, `t`, `r` | Start, stop or restart the selected server |
| `a`, `x` | Start or stop every server, in the right order |
| Enter | Show the server's log; `:` in the log sends a command to its console |
| `d` | Check the network |
| `c`, `b` | Create or back up the database |
| `u` | Uninstall the selected server |

On a network spread over several machines, run it on each one. It controls the servers on that machine and shows
whether the others answer.

### Consoles and operators

A server installed as a service has no terminal. Reach its console with `canopyctl`, from the network folder on the
machine it runs on:

```sh
canopyctl op YourName            # makes you an operator on every backend on this machine (--remove takes it away)
canopyctl console alpha list     # sends one command to alpha's console and shows the answer
canopyctl console alpha          # types commands to alpha's console until Ctrl-C; the server keeps running
```

Only root can write to a console, so these commands use `sudo`. Operators are kept per backend, as in vanilla
Minecraft, so use `canopyctl op` rather than `/op` on one server.

The gateway's console accepts `drain`, which moves every player to another gateway before a restart.

### Database backups

`canopyctl database backup` writes a backup of the database to `backups/` in the network folder.
`canopyctl database status` checks that the database answers.

## Updating Canopy

1. Download the new release and verify it as in Step 1.
2. From the network folder, run `canopyctl release /path/to/the/release`, then `canopyctl render`.
3. Install each server's folder again.

## Renewing certificates

Each server's certificate and the network license last 30 days, and the network authority that signs them lasts 90.
`canopyctl doctor` warns two weeks before anything expires.

To renew the server certificates and the license, from the network folder:

```sh
canopyctl renew --all
canopyctl render
```

Then install each server's folder again and restart it. The old certificates stay valid until they expire, so the
restarts can be spread out.

Renewing the network authority needs the root key (`authority/root.key`) back in the network folder:

```sh
canopyctl renew --authority
canopyctl render
```

This also renews every server's certificate. Install and restart all servers together, because servers under the old
and the new authority do not accept each other. Then take the root key offline again.

## Uninstalling

From the network folder, on the machine the servers run on:

```sh
canopyctl uninstall alpha        # one server, or --all for every server of the network on this machine
canopyctl database remove        # backs up the database to backups/, then deletes it and its accounts
```

`uninstall` stops each server and removes its service, settings and system user. Once no Canopy server is left on
the machine, it also removes the shared code under `/opt/canopy`. Each server's folder in `/srv/canopy`, with its
world and player data, is kept unless you add `--purge`. Both commands ask you to type the server's name (or `delete`)
to confirm, as does `u` in the management screen.

MariaDB, the firewall, time sync and security updates are left as they are (`sudo apt purge mariadb-server` removes
MariaDB). The network folder is not changed, so the servers can be installed again from it.

## Setting up without onboarding

These are the commands onboarding runs (`canopyctl` is `tools/canopyctl` in the release). You can run them yourself
instead:

```sh
canopyctl init survival --dir survival --release . --database-url jdbc:mariadb://DB_HOST:3306/canopy --database-user canopy
cd survival
canopyctl add-backend alpha --host ALPHA_PRIVATE_ADDRESS
canopyctl add-backend beta --host BETA_PRIVATE_ADDRESS
canopyctl add-gateway edge --host EDGE_PRIVATE_ADDRESS --public-host EDGE_PUBLIC_ADDRESS
canopyctl seam alpha beta --x 0
canopyctl release /path/to/the/release    # checks the signature and every file
canopyctl generate --radius 5000          # pre-generates the world; a large radius takes hours
                                          # or: canopyctl import-world /path/to/world
canopyctl render                          # writes each server's folder
canopyctl doctor                          # checks the network before you install it
```

To add a backend, add it and a seam to its western neighbour, for example
`canopyctl add-backend gamma --host GAMMA_PRIVATE_ADDRESS` and `canopyctl seam beta gamma --x 2000`.

Servers set up this way ask you to accept the terms in `canopy-terms.txt`.

## Getting help

Every warning and error has a code, such as `CNP-7029`. To save a report with addresses, names and secrets removed:

```sh
canopyctl report NODE --log-file FILE --config-file FILE --save-file report.json
```

Attach the report and the error code to an issue at https://github.com/FolksyPizza/Canopy/issues.

## Known issues

- **A force-loaded chunk across the seam stops a backend at "Preparing spawn area"** when it starts. Run
  `/forceload remove` for such chunks before stopping. If a backend is already waiting there, stop it and move
  `world/data/chunks.dat` aside.
- **Respawning at a bed or anchor on the other side of the seam** can leave the player on the death screen. Respawns
  without a bed are not affected.
- **Stopping a backend while it is still starting** (before its log says `Done`) can take three minutes, until
  systemd stops it. Nothing is lost, and it starts normally next time. Wait for `Done` before stopping or restarting
  a server you have just started.
- **The first move into a backend after it starts** takes a few seconds while it warms up, and a player may be held
  at the seam briefly.
- **The strip across the seam shows blocks only.** Mobs, items and players on the other side appear once you cross.
  Mobs, items, water, lava and redstone do not carry across the seam yet.
- **Seams are lines of constant X,** so a world is always split into bands from west to east.
