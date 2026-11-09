# Canopy

Canopy lets a Minecraft network run one world on more than one server. Each server simulates its own part of the
world, and players move between them as if it were a single server, keeping their inventory, position and chat.

It's in private development. We're working toward the first official release and will post it here when it's ready.

## How it works

A gateway sits in front of the servers and holds each player's connection. When a player crosses into a part of the
world that another server runs, the gateway hands them over, along with everything about them, and the client
carries on without reconnecting. The servers coordinate with each other directly, and each one has to prove who it
is before the network lets it take part.

## What's coming

- Several servers sharing a single dimension, with boundaries set by the network
- Updating and restarting servers without sending players away
- More Minecraft versions, and Bedrock players through Geyser
- Tools for setting up a network and adding servers to it

## Source and releases

The source code isn't public. Official builds will be published under [Releases](../../releases) with the terms
that apply to them.

The code that used to be in this repository was an early prototype. It isn't maintained and shouldn't be used in
production. It stays under the licence it was published with.

Copyright (c) 2025-2026 William W. (FolksyPizza). All rights reserved.
