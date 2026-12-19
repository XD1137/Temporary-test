# PlayerKernelProbe

A disposable ViaProxy plugin for investigating whether an independent second backend session can coexist with the active client session.

## Completed experiments

### 1. Separate channel model

The initial probe confirmed that ViaProxy's client-to-proxy and proxy-to-server sides are separate Netty channels.

### 2. Second ProxyConnection and backend pipeline

The probe created a second `ProxyConnection` bound to the existing client channel, initialized a separate Via backend pipeline and connected a second backend TCP channel. The primary connection's `PROXY_CONNECTION_ATTRIBUTE_KEY` remained unchanged.

### 3. Independent STATUS round-trip

The secondary backend completed a real STATUS handshake, received `S2CStatusResponsePacket`, sent a ping, and received the matching pong. This verified independent packet-registry state and a complete STATUS request/response exchange.

## Current experiment: isolated offline LOGIN and CONFIGURATION

The current probe now:

- creates a separate secondary `ProxyConnection` using the same client channel without replacing the primary session attribute;
- assigns a generated offline test name (`PKProbeXXXXXXXX`) and the standard `OfflinePlayer:<name>` UUID;
- stores the login hello and GameProfile on the secondary connection only;
- sends an independent handshake with `IntendedState.LOGIN`;
- changes only the secondary backend packet registry to `ConnectionState.LOGIN`;
- sends a real `C2SLoginHelloPacket` with the generated name and offline UUID;
- recognizes login compression, login success, login disconnect, and encryption requests;
- sends `C2SLoginAcknowledgedPacket` after login success and switches only the secondary backend registry to CONFIGURATION;
- answers known-pack selection with an empty accepted-pack list, answers configuration cookie requests with an absent payload, and echoes configuration keep-alives;
- acknowledges `S2CConfigFinishConfigurationPacket` and switches only the secondary backend registry to PLAY;
- closes the secondary channel after a result or timeout.

The probe deliberately does not call `ProxyConnection.setClientVersion()`, because that setter mutates the packet registry on the shared client channel. It initializes only the secondary connection's private client-version field.

### Expected interpretation

- `OFFLINE LOGIN PROBE PASS`: the backend accepted the independent offline identity and returned its login-success packet.
- `SECOND LOGIN REQUIRES SERVER AUTHENTICATION`: the backend requested encryption/session authentication; this offline-only probe stops without fabricating credentials.
- `SECOND LOGIN DISCONNECT`: the backend rejected the probe identity or login attempt; inspect the server's reason.
- timeout / decoder error: inconclusive; inspect the log and packet-state handling before drawing conclusions.

## Scope and limitations

A successful LOGIN response proves only that the backend accepted the independent offline identity. The current CONFIGURATION extension attempts the protocol acknowledgements needed to reach PLAY, but has not yet been validated against a live backend. Even a successful CONFIGURATION-to-PLAY transition does not prove that packets can be safely routed to the original client. Those are separate experiments.

The current test targets the same backend endpoint as the primary session. The generated offline username is intentionally different to avoid a duplicate-name collision with the already logged-in player.

This repository is disposable. Remove its code files after the PlayerKernel investigation is complete.
