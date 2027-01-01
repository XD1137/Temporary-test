# PlayerKernelProbe

This repository was a disposable ViaProxy plugin used to investigate whether an independent second backend session could coexist with the active client session while developing PlayerKernel.

## Investigation completed

The probe explored:

- ViaProxy's separate client-to-proxy and proxy-to-server Netty channels;
- creating a second `ProxyConnection` with an independent backend pipeline;
- an isolated STATUS round-trip against a backend; and
- an offline LOGIN/CONFIGURATION probe using a separate secondary session without replacing the primary connection.

The investigation is finished, and the temporary plugin source and Gradle build files have been removed. This repository now keeps only this README as a record of its purpose and the `LICENSE`; no plugin code or build output is maintained here.

PlayerKernel is now developed and maintained in [Minecraft-Tunnel-Local](https://github.com/MITS-CN/Minecraft-Tunnel-Local) under its `PlayerKernel/` directory. Its original upstream repository is [XD1137/PlayerKernel](https://github.com/XD1137/PlayerKernel).
