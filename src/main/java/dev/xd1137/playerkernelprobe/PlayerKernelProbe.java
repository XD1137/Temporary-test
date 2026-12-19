package dev.xd1137.playerkernelprobe;

import com.mojang.authlib.GameProfile;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.buffer.ByteBuf;
import io.netty.channel.SimpleChannelInboundHandler;
import net.raphimc.netminecraft.constants.ConnectionState;
import net.raphimc.netminecraft.constants.IntendedState;
import net.raphimc.netminecraft.constants.MCPipeline;
import net.raphimc.netminecraft.constants.MCPackets;
import net.raphimc.netminecraft.constants.PacketDirection;
import net.raphimc.netminecraft.packet.Packet;
import net.raphimc.netminecraft.packet.UnknownPacket;
import net.raphimc.netminecraft.packet.impl.handshaking.C2SHandshakingClientIntentionPacket;
import net.raphimc.netminecraft.packet.impl.login.C2SLoginHelloPacket;
import net.raphimc.netminecraft.packet.impl.login.S2CLoginCompressionPacket;
import net.raphimc.netminecraft.packet.impl.login.S2CLoginDisconnectPacket;
import net.raphimc.netminecraft.packet.impl.login.S2CLoginGameProfilePacket;
import net.raphimc.netminecraft.packet.impl.login.S2CLoginHelloPacket;
import net.raphimc.netminecraft.packet.impl.login.C2SLoginAcknowledgedPacket;
import net.raphimc.netminecraft.packet.impl.play.C2SPlayKeepAlivePacket;
import net.raphimc.netminecraft.packet.impl.play.S2CPlayKeepAlivePacket;
import net.raphimc.netminecraft.packet.registry.PacketRegistry;
import net.raphimc.netminecraft.packet.impl.configuration.C2SConfigCookieResponsePacket;
import net.raphimc.netminecraft.packet.impl.configuration.C2SConfigFinishConfigurationPacket;
import net.raphimc.netminecraft.packet.impl.configuration.C2SConfigKeepAlivePacket;
import net.raphimc.netminecraft.packet.impl.configuration.C2SConfigSelectKnownPacksPacket;
import net.raphimc.netminecraft.packet.impl.configuration.S2CConfigCookieRequestPacket;
import net.raphimc.netminecraft.packet.impl.configuration.S2CConfigDisconnectPacket;
import net.raphimc.netminecraft.packet.impl.configuration.S2CConfigFinishConfigurationPacket;
import net.raphimc.netminecraft.packet.impl.configuration.S2CConfigKeepAlivePacket;
import net.raphimc.netminecraft.packet.impl.configuration.S2CConfigSelectKnownPacksPacket;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import net.raphimc.viaproxy.ViaProxy;
import net.raphimc.viaproxy.plugins.ViaProxyPlugin;
import net.raphimc.viaproxy.plugins.events.ClientLoggedInEvent;
import net.raphimc.viaproxy.proxy.proxy2server.Proxy2ServerChannelInitializer;
import net.raphimc.viaproxy.proxy.session.ProxyConnection;

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Comparator;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.io.IOException;

public final class PlayerKernelProbe extends ViaProxyPlugin {

    private final AtomicBoolean secondProbeStarted = new AtomicBoolean();

    @Override
    public void onEnable() {
        System.out.println("[PlayerKernelProbe] Loaded; waiting for a client login.");
        ViaProxy.EVENT_MANAGER.register(
                (Consumer<ClientLoggedInEvent>) event -> inspect(event.getProxyConnection()),
                ClientLoggedInEvent.class
        );
    }

    private void inspect(final ProxyConnection connection) {
        final Channel clientChannel = connection.getC2P();
        final Channel backendChannel = connection.getChannel();

        System.out.println("[PlayerKernelProbe] Primary connected; clientVersion="
                + connection.getClientVersion().getOriginalVersion()
                + ", serverVersion=" + connection.getServerVersion().getOriginalVersion());

        if (clientChannel != null && backendChannel != null && clientChannel != backendChannel) {
            startOfflineLoginProbe(connection);
        } else {
            System.out.println("[PlayerKernelProbe] LOGIN PROBE ABORTED: primary channels are unavailable.");
        }
    }

    private void startOfflineLoginProbe(final ProxyConnection primary) {
        if (!this.secondProbeStarted.compareAndSet(false, true)) {
            System.out.println("[PlayerKernelProbe] Secondary login probe already started; skipping.");
            return;
        }

        final Channel clientChannel = primary.getC2P();
        final Channel primaryBackend = primary.getChannel();
        final SocketAddress targetAddress = primaryBackend.remoteAddress();
        if (!(targetAddress instanceof InetSocketAddress backendAddress)
                || primary.getClientVersion() == null || primary.getServerVersion() == null) {
            System.out.println("[PlayerKernelProbe] LOGIN PROBE ABORTED: missing backend address or protocol metadata.");
            return;
        }

        // Offline-mode test identity. It is intentionally distinct from the already logged-in client.
        final String probeName = "PKProbe" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
        final UUID offlineUuid = UUID.nameUUIDFromBytes(("OfflinePlayer:" + probeName).getBytes(StandardCharsets.UTF_8));
        final C2SLoginHelloPacket loginHello = new C2SLoginHelloPacket(probeName);
        loginHello.uuid = offlineUuid;
        final GameProfile probeProfile = new GameProfile(offlineUuid, probeName);

        try {
            /*
             * Do not call setClientVersion(): it mutates the packet registry on the shared client channel.
             * Only the secondary ProxyConnection's private clientVersion field is initialized.
             */
            final java.util.concurrent.atomic.AtomicReference<ProxyConnection> secondaryConnectionRef =
                    new java.util.concurrent.atomic.AtomicReference<>();
            final AtomicInteger unhandledPacketCount = new AtomicInteger();
            final AtomicInteger unknownPacketCount = new AtomicInteger();
            final AtomicBoolean firstUnknownPacketLogged = new AtomicBoolean();
            final AtomicBoolean loginAccepted = new AtomicBoolean();
            final AtomicBoolean playPhaseArmed = new AtomicBoolean();
            final AtomicInteger firstPlayPacketCount = new AtomicInteger();
            final ConcurrentHashMap<String, LongAdder> unhandledByType = new ConcurrentHashMap<>();
            final ProxyConnection secondary = new ProxyConnection(
                    new Proxy2ServerChannelInitializer(() -> new SimpleChannelInboundHandler<Packet>() {
                        @Override
                        public void channelActive(final ChannelHandlerContext ctx) throws Exception {
                            installPacketTrace(ctx.channel());
                            registerSecondaryLoginPacket(ctx.channel());
                            super.channelActive(ctx);
                            System.out.println("[PlayerKernelProbe] SECOND backend active: id="
                                    + ctx.channel().id().asShortText() + " remote=" + ctx.channel().remoteAddress());
                        }

                        @Override
                        protected void channelRead0(final ChannelHandlerContext ctx, final Packet packet) {
                            if (playPhaseArmed.get() && firstPlayPacketCount.getAndIncrement() < 20) {
                                if (packet instanceof UnknownPacket unknown) {
                                    final PacketRegistry registry = ctx.channel()
                                            .attr(MCPipeline.PACKET_REGISTRY_ATTRIBUTE_KEY).get();
                                    final MCPackets mappedType = registry == null ? null : MCPackets.getPacket(
                                            registry.getConnectionState(), PacketDirection.CLIENTBOUND,
                                            registry.getProtocolVersion(), unknown.packetId);
                                    System.out.println("[PlayerKernelProbe] SECOND PLAY PHASE PACKET RECEIVED: UnknownPacket id=0x"
                                            + Integer.toHexString(unknown.packetId) + " mappedType=" + mappedType
                                            + " registered=" + isPacketTypeRegistered(registry, mappedType)
                                            + " bytes=" + (unknown.data == null ? -1 : unknown.data.length));
                                } else if (packet instanceof S2CLoginPlayPacket login) {
                                    System.out.println("[PlayerKernelProbe] SECOND PLAY LOGIN DECODED: entityId="
                                            + login.entityId + ", hardcore=" + login.hardcore
                                            + ", dimensions=" + login.dimensionNames
                                            + ", maxPlayers=" + login.maxPlayers
                                            + ", viewDistance=" + login.viewDistance
                                            + ", simulationDistance=" + login.simulationDistance
                                            + ", dimension=" + login.dimensionName
                                            + ", dimensionType=" + login.dimensionType
                                            + ", gameMode=" + login.gameMode
                                            + ", previousGameMode=" + login.previousGameMode
                                            + ", onlineMode=" + login.onlineMode
                                            + ", enforcesSecureChat=" + login.enforcesSecureChat
                                            + ", unreadBytes=" + login.unreadBytes);
                                } else {
                                    final PacketRegistry registry = ctx.channel()
                                            .attr(MCPipeline.PACKET_REGISTRY_ATTRIBUTE_KEY).get();
                                    System.out.println("[PlayerKernelProbe] SECOND PLAY PACKET #"
                                            + firstPlayPacketCount.get() + ": " + packet.getClass().getName()
                                            + ", registryState=" + (registry == null ? null : registry.getConnectionState()));
                                }
                            }
                            if (packet instanceof S2CLoginCompressionPacket compression) {
                                ctx.channel().attr(MCPipeline.COMPRESSION_THRESHOLD_ATTRIBUTE_KEY)
                                        .set(compression.compressionThreshold);

                            } else if (packet instanceof S2CLoginHelloPacket encryptionRequest) {
                                System.out.println("[PlayerKernelProbe] SECOND LOGIN REQUIRES SERVER AUTHENTICATION: "
                                        + "received encryption request; this probe is offline-mode only. "
                                        + "serverId=" + encryptionRequest.serverId);
                                ctx.close();
                            } else if (packet instanceof S2CLoginGameProfilePacket success) {
                                loginAccepted.set(true);
                                System.out.println("[PlayerKernelProbe] SECOND LOGIN SUCCESS: server accepted "
                                        + success.name + " uuid=" + success.uuid);
                                System.out.println("[PlayerKernelProbe] OFFLINE LOGIN PROBE PASS; entering CONFIGURATION.");
                                ctx.writeAndFlush(new C2SLoginAcknowledgedPacket()).addListener(f -> {
                                    if (f.isSuccess()) {
                                        secondaryConnectionRef.get().setP2sConnectionState(ConnectionState.CONFIGURATION);
                                        System.out.println("[PlayerKernelProbe] SECOND LOGIN ACK SENT; registry state=CONFIGURATION");
                                    } else {
                                        System.out.println("[PlayerKernelProbe] SECOND LOGIN ACK FAILED: " + f.cause());
                                        ctx.close();
                                    }
                                });
                            } else if (packet instanceof S2CConfigSelectKnownPacksPacket knownPacks) {
                                ctx.writeAndFlush(new C2SConfigSelectKnownPacksPacket(List.of()));
                            } else if (packet instanceof S2CConfigCookieRequestPacket cookieRequest) {
                                ctx.writeAndFlush(new C2SConfigCookieResponsePacket(cookieRequest.key, null));
                            } else if (packet instanceof S2CConfigKeepAlivePacket keepAlive) {
                                ctx.writeAndFlush(new C2SConfigKeepAlivePacket(keepAlive.id));
                            } else if (packet instanceof S2CConfigFinishConfigurationPacket) {
                                System.out.println("[PlayerKernelProbe] CONFIGURATION complete; entering PLAY.");
                                ctx.writeAndFlush(new C2SConfigFinishConfigurationPacket()).addListener(f -> {
                                    if (f.isSuccess()) {
                                        secondaryConnectionRef.get().setP2sConnectionState(ConnectionState.PLAY);
                                        enablePacketTrace(ctx.channel());
                                        playPhaseArmed.set(true);
                                        dumpViaState("SECOND_AFTER_CONFIG", secondaryConnectionRef.get());
                                        System.out.println("[PlayerKernelProbe] SECOND CONFIG FINISH ACK SENT; registry state=PLAY; awaiting first PLAY packet.");
                                    } else {
                                        System.out.println("[PlayerKernelProbe] SECOND CONFIG FINISH ACK FAILED: " + f.cause());
                                        ctx.close();
                                    }
                                });
                            } else if (packet instanceof S2CLoginPlayPacket) {
                                // Successfully decoded and retained above; no response is required.
                            } else if (packet instanceof S2CPlayKeepAlivePacket keepAlive) {
                                ctx.writeAndFlush(new C2SPlayKeepAlivePacket(keepAlive.id));
                            } else if (packet instanceof S2CConfigDisconnectPacket disconnect) {
                                System.out.println("[PlayerKernelProbe] SECOND CONFIG DISCONNECT: " + disconnect.reason);
                                ctx.close();
                            } else if (packet instanceof S2CLoginDisconnectPacket disconnect) {
                                System.out.println("[PlayerKernelProbe] SECOND LOGIN DISCONNECT: " + disconnect.reason);
                                ctx.close();
                            } else {
                                unhandledPacketCount.incrementAndGet();
                                final String packetDescription;
                                if (packet instanceof UnknownPacket unknown) {
                                    unknownPacketCount.incrementAndGet();
                                    final PacketRegistry registry = ctx.channel()
                                            .attr(MCPipeline.PACKET_REGISTRY_ATTRIBUTE_KEY).get();
                                    final MCPackets mappedType = registry == null ? null : MCPackets.getPacket(
                                            registry.getConnectionState(), PacketDirection.CLIENTBOUND,
                                            registry.getProtocolVersion(), unknown.packetId);
                                    packetDescription = "UnknownPacket[id=0x" + Integer.toHexString(unknown.packetId)
                                            + ",mappedType=" + mappedType
                                            + ",registered=" + isPacketTypeRegistered(registry, mappedType)
                                            + ",bytes=" + (unknown.data == null ? -1 : unknown.data.length) + "]";
                                } else {
                                    packetDescription = packet.getClass().getName();
                                }
                                final String packetTypeKey;
                                if (packet instanceof UnknownPacket unknown) {
                                    final PacketRegistry registry = ctx.channel()
                                            .attr(MCPipeline.PACKET_REGISTRY_ATTRIBUTE_KEY).get();
                                    final MCPackets mappedType = registry == null ? null : MCPackets.getPacket(
                                            registry.getConnectionState(), PacketDirection.CLIENTBOUND,
                                            registry.getProtocolVersion(), unknown.packetId);
                                    packetTypeKey = mappedType == null
                                            ? "UNKNOWN_ID_0x" + Integer.toHexString(unknown.packetId)
                                            : mappedType.name();
                                } else {
                                    packetTypeKey = packet.getClass().getSimpleName();
                                }
                                unhandledByType.computeIfAbsent(packetTypeKey, ignored -> new LongAdder()).increment();
                                if (firstUnknownPacketLogged.compareAndSet(false, true)) {
                                    System.out.println("[PlayerKernelProbe] SECOND UNHANDLED PACKET (first only): "
                                            + packetDescription
                                            + "; subsequent packets are counted by type without per-packet logging.");
                                }
                            }
                        }

                        @Override
                        public void channelInactive(final ChannelHandlerContext ctx) throws Exception {
                            System.out.println("[PlayerKernelProbe] Secondary backend closed.");
                            super.channelInactive(ctx);
                        }

                        @Override
                        public void exceptionCaught(final ChannelHandlerContext ctx, final Throwable cause) {
                            System.out.println("[PlayerKernelProbe] SECOND login handler error: " + cause);
                            ctx.close();
                        }
                    }),
                    clientChannel
            );

            secondaryConnectionRef.set(secondary);

            final Field clientVersionField = ProxyConnection.class.getDeclaredField("clientVersion");
            clientVersionField.setAccessible(true);
            clientVersionField.set(secondary, primary.getClientVersion());

            // Keep identity state local to the secondary ProxyConnection.
            secondary.setLoginHelloPacket(loginHello);
            secondary.setGameProfile(probeProfile);

            System.out.println("[PlayerKernelProbe] Opening independent backend session to " + targetAddress + ".");

            clientChannel.closeFuture().addListener(ignored -> {
                final Channel second = secondary.getChannel();
                if (second != null) second.close();
            });

            secondary.connectToServer(targetAddress, primary.getServerVersion())
                    .addListener((ChannelFutureListener) future -> {
                        if (!future.isSuccess()) {
                            System.out.println("[PlayerKernelProbe] SECOND LOGIN CONNECT FAILED: " + future.cause());
                            return;
                        }

                        final Channel secondBackend = future.channel();
                        System.out.println("[PlayerKernelProbe] Secondary backend connected; sharedClientChannel="
                                + (secondary.getC2P() == clientChannel)
                                + ", primarySessionUnchanged=" + (ProxyConnection.fromChannel(clientChannel) == primary));

                        String handshakeHost = backendAddress.getHostString();
                        int handshakePort = backendAddress.getPort();
                        if (!ViaProxy.getConfig().getProxy().shouldRewriteHandshakePacket()
                                && primary.getClientHandshakeAddress() != null) {
                            handshakeHost = primary.getClientHandshakeAddress().getHost();
                            handshakePort = primary.getClientHandshakeAddress().getPort();
                        }

                        final C2SHandshakingClientIntentionPacket handshake =
                                new C2SHandshakingClientIntentionPacket(
                                        primary.getClientVersion().getOriginalVersion(),
                                        handshakeHost,
                                        handshakePort,
                                        IntendedState.LOGIN
                                );
                        System.out.println("[PlayerKernelProbe] Sending secondary LOGIN handshake (protocol="
                                + handshake.protocolVersion + ").");

                        secondBackend.writeAndFlush(handshake).addListener((ChannelFutureListener) handshakeFuture -> {
                            if (!handshakeFuture.isSuccess()) {
                                System.out.println("[PlayerKernelProbe] SECOND LOGIN HANDSHAKE FAILED: "
                                        + handshakeFuture.cause());
                                secondBackend.close();
                                return;
                            }

                            secondary.setP2sConnectionState(ConnectionState.LOGIN);
                            System.out.println("[PlayerKernelProbe] Secondary LOGIN handshake sent.");

                            secondBackend.writeAndFlush(loginHello).addListener((ChannelFutureListener) helloFuture -> {
                                if (helloFuture.isSuccess()) {
                                    System.out.println("[PlayerKernelProbe] Secondary login identity sent.");
                                } else {
                                    System.out.println("[PlayerKernelProbe] SECOND LOGIN HELLO FAILED: "
                                            + helloFuture.cause());
                                    secondBackend.close();
                                }
                            });
                        });

                        secondBackend.eventLoop().schedule(() -> {
                            if (secondBackend.isOpen()) {
                                final String unhandledSummary = unhandledByType.entrySet().stream()
                                        .sorted((left, right) -> Long.compare(
                                                right.getValue().sum(), left.getValue().sum()))
                                        .limit(20)
                                        .map(entry -> entry.getKey() + "=" + entry.getValue().sum())
                                        .collect(java.util.stream.Collectors.joining(", "));
                                System.out.println("[PlayerKernelProbe] Probe summary: loginAccepted="
                                        + loginAccepted.get() + ", firstPlayPacketReceived=" + (firstPlayPacketCount.get() > 0)
                                        + ", unhandledPackets=" + unhandledPacketCount.get()
                                        + ", unknownPackets=" + unknownPacketCount.get()
                                        + ", unhandledByType={" + unhandledSummary + "}"
                                        + ". Closing secondary channel.");
                                secondBackend.close();
                            }
                        }, 20, TimeUnit.SECONDS);
                    });
        } catch (Throwable throwable) {
            System.out.println("[PlayerKernelProbe] SECOND LOGIN PROBE FAILED: " + throwable);
            throwable.printStackTrace();
        }
    }

    private static boolean isPacketTypeRegistered(final PacketRegistry registry, final MCPackets packetType) {
        if (registry == null || packetType == null) return false;
        try {
            final Field packetMapField = Class.forName(
                    "net.raphimc.netminecraft.packet.registry.PacketRegistryImpl").getDeclaredField("registry");
            packetMapField.setAccessible(true);
            final Object packetMap = packetMapField.get(registry);
            return packetMap instanceof Map<?, ?> map && map.containsKey(packetType);
        } catch (Throwable ignored) {
            return false;
        }
    }

    /**
     * NetMinecraft currently maps the 26.3 S2C_LOGIN packet ID but its default
     * registry has no decoder. Register an isolated decoder on this secondary
     * channel's registry only; never touch the primary channel registry.
     */
    private static void registerSecondaryLoginPacket(final Channel channel) {
        try {
            final PacketRegistry registry = channel.attr(MCPipeline.PACKET_REGISTRY_ATTRIBUTE_KEY).get();
            if (registry == null || registry.getProtocolVersion() != 777) {
                System.out.println("[PlayerKernelProbe] SECOND S2C_LOGIN decoder not installed: "
                        + "expected protocol 777, registry=" + registry);
                return;
            }
            final Class<?> registryImpl = Class.forName(
                    "net.raphimc.netminecraft.packet.registry.PacketRegistryImpl");
            final Method register = registryImpl.getDeclaredMethod(
                    "registerPacket", MCPackets.class, Supplier.class);
            register.setAccessible(true);
            final Supplier<Packet> decoder = S2CLoginPlayPacket::new;
            register.invoke(registry, MCPackets.S2C_LOGIN, decoder);
            System.out.println("[PlayerKernelProbe] SECOND S2C_LOGIN decoder registered: "
                    + "protocol=" + registry.getProtocolVersion()
                    + ", primaryRegistryUntouched="
                    + (channel.attr(MCPipeline.PACKET_REGISTRY_ATTRIBUTE_KEY).get() == registry));
        } catch (Throwable throwable) {
            System.out.println("[PlayerKernelProbe] SECOND S2C_LOGIN decoder registration failed: " + throwable);
        }
    }

    /**
     * Minecraft Java 26.3 (protocol 777) Play Clientbound Login packet.
     * Field order follows the 26.3 protocol definition, including the
     * CommonPlayerSpawnInfo tail and the 26.2+ online-mode flags.
     */
    private static final class S2CLoginPlayPacket implements Packet {
        private int entityId;
        private boolean hardcore;
        private List<String> dimensionNames = List.of();
        private int maxPlayers;
        private int viewDistance;
        private int simulationDistance;
        private boolean reducedDebugInfo;
        private boolean enableRespawnScreen;
        private boolean doLimitedCrafting;
        private int dimensionType;
        private String dimensionName;
        private long hashedSeed;
        private int gameMode;
        private int previousGameMode;
        private boolean debug;
        private boolean flat;
        private String deathDimension;
        private long deathPosition;
        private int portalCooldown;
        private int seaLevel;
        private boolean onlineMode;
        private boolean enforcesSecureChat;
        private int unreadBytes;

        @Override
        public void read(final ByteBuf in, final int protocolVersion) {
            if (protocolVersion != 777) {
                throw new IllegalArgumentException("S2C_LOGIN decoder only supports protocol 777, got " + protocolVersion);
            }
            this.entityId = in.readInt();
            this.hardcore = in.readBoolean();
            final int dimensionCount = readVarInt(in);
            if (dimensionCount < 0 || dimensionCount > 4096) {
                throw new IllegalArgumentException("Invalid dimension count: " + dimensionCount);
            }
            final java.util.ArrayList<String> dimensions = new java.util.ArrayList<>(dimensionCount);
            for (int i = 0; i < dimensionCount; i++) dimensions.add(readString(in));
            this.dimensionNames = List.copyOf(dimensions);
            this.maxPlayers = readVarInt(in);
            this.viewDistance = readVarInt(in);
            this.simulationDistance = readVarInt(in);
            this.reducedDebugInfo = in.readBoolean();
            this.enableRespawnScreen = in.readBoolean();
            this.doLimitedCrafting = in.readBoolean();
            this.dimensionType = readVarInt(in);
            this.dimensionName = readString(in);
            this.hashedSeed = in.readLong();
            this.gameMode = in.readUnsignedByte();
            this.previousGameMode = in.readByte();
            this.debug = in.readBoolean();
            this.flat = in.readBoolean();
            if (in.readBoolean()) {
                this.deathDimension = readString(in);
                this.deathPosition = in.readLong();
            }
            this.portalCooldown = readVarInt(in);
            this.seaLevel = readVarInt(in);
            this.onlineMode = in.readBoolean();
            this.enforcesSecureChat = in.readBoolean();
            this.unreadBytes = in.readableBytes();
            if (this.unreadBytes != 0) {
                throw new IllegalArgumentException("S2C_LOGIN protocol 777 decoder left "
                        + this.unreadBytes + " unread bytes");
            }
        }

        @Override
        public void write(final ByteBuf out, final int protocolVersion) {
            throw new UnsupportedOperationException("S2C_LOGIN is clientbound and this probe decoder is read-only");
        }

        private static int readVarInt(final ByteBuf in) {
            int value = 0;
            int position = 0;
            byte current;
            do {
                if (position >= 35) throw new IllegalArgumentException("VarInt is too big");
                current = in.readByte();
                value |= (current & 0x7F) << position;
                position += 7;
            } while ((current & 0x80) != 0);
            return value;
        }

        private static String readString(final ByteBuf in) {
            final int length = readVarInt(in);
            if (length < 0 || length > in.readableBytes() || length > 32767 * 4) {
                throw new IllegalArgumentException("Invalid string byte length: " + length);
            }
            final byte[] bytes = new byte[length];
            in.readBytes(bytes);
            return new String(bytes, StandardCharsets.UTF_8);
        }
    }

    private static void installPacketTrace(final Channel channel) {
        try {
            String viaHandlerName = null;
            for (Map.Entry<String, ChannelHandler> entry : channel.pipeline().toMap().entrySet()) {
                final String name = entry.getKey();
                final ChannelHandler handler = entry.getValue();
                System.out.println("[PlayerKernelProbe] Pipeline handler: " + name + " (" + handler.getClass().getSimpleName() + ")");
                if (handler.getClass().getName().equals("net.raphimc.viaproxy.protocoltranslator.impl.ViaProxyViaCodec")) {
                    viaHandlerName = name;
                }
            }
            if (viaHandlerName == null) {
                System.out.println("[PlayerKernelProbe] PACKET TRACE NOT INSTALLED: ViaProxyViaCodec missing.");
                return;
            }
            channel.pipeline().addBefore(viaHandlerName, "playerkernel-trace-before-via", new PacketTraceHandler("BEFORE_VIA"));
            channel.pipeline().addBefore(MCPipeline.PACKET_CODEC_HANDLER_NAME, "playerkernel-trace-after-via", new PacketTraceHandler("AFTER_VIA"));
            System.out.println("[PlayerKernelProbe] PACKET TRACE INSTALLED around ViaProxyViaCodec.");
        } catch (Throwable throwable) {
            System.out.println("[PlayerKernelProbe] PACKET TRACE INSTALL FAILED: " + throwable);
        }
    }

    private static void enablePacketTrace(final Channel channel) {
        for (ChannelHandler handler : channel.pipeline().toMap().values()) {
            if (handler instanceof PacketTraceHandler traceHandler) {
                traceHandler.enabled = true;
            }
        }
        System.out.println("[PlayerKernelProbe] PLAY packet tracing enabled.");
    }

    private static final class PacketTraceHandler extends ChannelInboundHandlerAdapter {
        private final String label;
        private final AtomicInteger logged = new AtomicInteger();
        private volatile boolean enabled;
        private PacketTraceHandler(final String label) { this.label = label; }
        @Override
        public void channelRead(final ChannelHandlerContext ctx, final Object msg) throws Exception {
            if (this.enabled && msg instanceof ByteBuf buffer && this.logged.getAndIncrement() < 8) {
                final int length = buffer.readableBytes();
                final int previewLength = Math.min(length,
                        "AFTER_VIA".equals(this.label) && this.logged.get() == 1 && length <= 128 ? length : 12);
                final StringBuilder hex = new StringBuilder(previewLength * 3);
                for (int i = 0; i < previewLength; i++) {
                    if (i > 0) hex.append(' ');
                    final int value = buffer.getUnsignedByte(buffer.readerIndex() + i);
                    if (value < 16) hex.append('0');
                    hex.append(Integer.toHexString(value));
                }
                System.out.println("[PlayerKernelProbe] PACKET TRACE " + this.label + " bytes=" + length + " hex=" + hex);
            }
            ctx.fireChannelRead(msg);
        }
    }
    private static void dumpViaState(final String label, final ProxyConnection connection) {
        try {
            final Channel channel = connection.getChannel();
            final Object registry = channel == null ? null
                    : channel.attr(MCPipeline.PACKET_REGISTRY_ATTRIBUTE_KEY).get();
            if (registry != null) {
                System.out.println("[PlayerKernelProbe] REGISTRY " + label + ": class="
                        + registry.getClass().getName());
                for (String name : List.of("getProtocolVersion", "getConnectionState")) {
                    try {
                        System.out.println("[PlayerKernelProbe] REGISTRY " + label + ": " + name + "="
                                + registry.getClass().getMethod(name).invoke(registry));
                    } catch (NoSuchMethodException ignored) {
                        System.out.println("[PlayerKernelProbe] REGISTRY " + label + ": " + name + "=<unavailable>");
                    }
                }
            } else {
                System.out.println("[PlayerKernelProbe] REGISTRY " + label + ": null");
            }

            final Object user = connection.getUserConnection();
            if (user == null) {
                System.out.println("[PlayerKernelProbe] VIA " + label + ": userConnection=null");
                return;
            }
            System.out.println("[PlayerKernelProbe] VIA " + label + ": userClass=" + user.getClass().getName()
                    + " active=" + user.getClass().getMethod("isActive").invoke(user));
            final Object info = user.getClass().getMethod("getProtocolInfo").invoke(user);
            for (String name : List.of("protocolVersion", "serverProtocolVersion",
                    "getClientState", "getServerState")) {
                try {
                    System.out.println("[PlayerKernelProbe] VIA " + label + ": " + name + "="
                            + info.getClass().getMethod(name).invoke(info));
                } catch (NoSuchMethodException ignored) {
                    System.out.println("[PlayerKernelProbe] VIA " + label + ": " + name + "=<unavailable>");
                }
            }
            final Object pipeline = info.getClass().getMethod("getPipeline").invoke(info);
            System.out.println("[PlayerKernelProbe] VIA " + label + ": pipelineClass="
                    + pipeline.getClass().getName() + " pipeline=" + pipeline);
        } catch (Throwable throwable) {
            System.out.println("[PlayerKernelProbe] VIA/REGISTRY " + label + " DIAGNOSTIC FAILED: " + throwable);
        }
    }

    private static void printChannel(final String label, final Channel channel) {
        if (channel == null) {
            System.out.println("[PlayerKernelProbe] " + label + "=null");
            return;
        }
        System.out.println("[PlayerKernelProbe] " + label
                + " id=" + channel.id().asShortText()
                + " class=" + channel.getClass().getName()
                + " open=" + channel.isOpen()
                + " active=" + channel.isActive()
                + " remote=" + channel.remoteAddress());
    }
}
