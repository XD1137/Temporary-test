# PlayerKernelProbe

A deliberately small, disposable ViaProxy plugin used to inspect the live connection model before implementing PlayerKernel.

## What this probe checks

When a player logs in, it records:

- the client-to-proxy channel returned by `ProxyConnection#getC2P()`;
- the proxy-to-server channel inherited from `NetClient#getChannel()`;
- whether those channels are distinct and open;
- the public `ProxyConnection` constructors and relevant connection methods.

This first probe is observational only. It does not redirect, disconnect, or mutate the player's session.

## Build

Use the same ViaProxy JAR that the target proxy actually runs. Place it at:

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

This is not PlayerKernel and does not change NekoProxy/NekoGate. After the API and channel ownership are confirmed, the next isolated experiment can attempt a second `ProxyConnection` using the same client channel and a separate backend connection.

The repository is disposable. Remove the experiment source and build files after testing.
