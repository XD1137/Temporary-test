# PlayerKernelProbe

A disposable ViaProxy plugin for investigating whether a second backend connection can coexist with the active client session.

## What this probe checks

When a player logs in, it records the active client and backend channels, then attempts an isolated second backend connection:

- creates a second `ProxyConnection` bound to the same client channel;
- initializes a separate ViaProxy backend pipeline and Via `UserConnection`;
- connects to the same backend endpoint as the primary session;
- verifies the secondary channel's packet registry, protocol version, and initial connection state;
- sends a real `C2SHandshakingClientIntentionPacket` with `IntendedState.STATUS`;
- switches only the secondary session's backend packet registry to `ConnectionState.STATUS` after the handshake write succeeds;
- sends `C2SStatusRequestPacket`, logs the returned `S2CStatusResponsePacket`, then sends a status ping and waits for the matching pong;
- closes only the secondary backend after the pong, or after a 15-second timeout; a client disconnect also closes the secondary backend.

The probe deliberately does not replace the client channel's `PROXY_CONNECTION_ATTRIBUTE_KEY`. It also copies the client protocol version into the secondary session's private field by reflection instead of calling `setClientVersion()`, because that setter changes the packet registry on the shared client channel.

The STATUS round-trip is intentionally used before attempting LOGIN: it verifies that the secondary connection can independently encode a handshake, change its own protocol state, decode a server response, and complete a ping/pong exchange without authenticating a second player or forwarding packets to the shared client channel. A successful STATUS round-trip is not proof that two fully independent gameplay sessions can share one client.

## Build

Use the exact ViaProxy JAR that the target proxy runs. Place it at:

```
libs/ViaProxy.jar
```

Then run:

```powershell
gradle clean build
```

The plugin JAR is produced under `build/libs/`.

## Run

Copy `PlayerKernelProbe-0.1.0.jar` into ViaProxy's `plugins` directory, start ViaProxy, and connect one test player. Find the `[PlayerKernelProbe]` lines in the console.

## Scope

This is not PlayerKernel and does not change NekoProxy/NekoGate. The temporary repository is disposable; remove the experiment source and build files after testing.
