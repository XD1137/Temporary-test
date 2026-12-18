# PlayerKernelProbe

A disposable ViaProxy plugin for investigating whether a second backend connection can coexist with the active client session.

## What this probe checks

When a player logs in, it records the active client and backend channels, then attempts one isolated second backend connection:

- creates a second `ProxyConnection` bound to the same client channel;
- initializes a separate ViaProxy backend pipeline and Via `UserConnection`;
- connects to the same backend endpoint as the primary session;
- does not send a handshake, login packet, or gameplay packet;
- discards any packets received by the second backend handler;
- checks after five seconds whether the primary client/backend and secondary backend are all still open;
- prints the secondary Netty pipeline and packet-registry API before closing the secondary backend; this is the discovery step for the next handshake experiment;
- closes the secondary backend after the check, and also closes it if the client disconnects.

The probe deliberately does not replace the client channel's `PROXY_CONNECTION_ATTRIBUTE_KEY`. It also copies the client protocol version into the secondary session's private field by reflection instead of calling `setClientVersion()`, because that setter changes the packet registry on the shared client channel.

The current probe still does not send a Minecraft handshake. It locates the packet registry through `net.raphimc.netminecraft.constants.MCPipeline` and prints the runtime registry API so the next step can use the exact packet/state API rather than guessing. This is an isolated transport/pipeline experiment, not proof that two fully independent gameplay sessions can share one client.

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
