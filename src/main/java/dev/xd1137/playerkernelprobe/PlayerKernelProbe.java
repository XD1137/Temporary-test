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
import net.raphimc.netminecraft.packet.Packet;
import net.raphimc.netminecraft.packet.UnknownPacket;
import net.raphimc.netminecraft.packet.impl.handshaking.C2SHandshakingClientIntentionPacket;
import net.raphimc.netminecraft.packet.impl.login.C2SLoginHelloPacket;
import net.raphimc.netminecraft.packet.impl.login.S2CLoginCompressionPacket;
import net.raphimc.netminecraft.packet.impl.login.S2CLoginDisconnectPacket;
import net.raphimc.netminecraft.packet.impl.login.S2CLoginGameProfilePacket;
import net.raphimc.netminecraft.packet.impl.login.S2CLoginHelloPacket;
import net.raphimc.netminecraft.packet.impl.login.C2SLoginAcknowledgedPacket;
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
import java.util.function.Consumer;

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

        System.out.println("[PlayerKernelProbe] ===== PRIMARY SESSION =====");
        printChannel("client->proxy", clientChannel);
        printChannel("primary proxy->server", backendChannel);
        System.out.println("[PlayerKernelProbe] primaryClientVersion=" + connection.getClientVersion());
        System.out.println("[PlayerKernelProbe] primaryServerVersion=" + connection.getServerVersion());
        System.out.println("[PlayerKernelProbe] primaryGameProfile="
                + (connection.getGameProfile() == null ? "null" : connection.getGameProfile().id() + "/" + connection.getGameProfile().name()));
        System.out.println("[PlayerKernelProbe] primaryLoginHello="
                + (connection.getLoginHelloPacket() == null ? "null" : connection.getLoginHelloPacket().name));
        System.out.println("[PlayerKernelProbe] primaryUserOptionsType="
                + (connection.getUserOptions() == null ? "null" : connection.getUserOptions().getClass().getName()));
        dumpViaState("PRIMARY", connection);

        System.out.println("[PlayerKernelProbe] ===== CONSTRUCTOR API =====");
        for (Constructor<?> constructor : ProxyConnection.class.getConstructors()) {
            System.out.println("[PlayerKernelProbe] " + constructor);
        }
        System.out.println("[PlayerKernelProbe] ===== CONNECTION API =====");
        Arrays.stream(ProxyConnection.class.getMethods())
                .filter(method -> method.getName().matches(
                        "initialize|connectToServer|getC2P|getChannel|getUserConnection|setUserConnection|getClientVersion|getServerVersion|setClientVersion|setP2sConnectionState|setLoginHelloPacket|setGameProfile"))
                .sorted(Comparator.comparing(Method::getName))
                .forEach(method -> System.out.println("[PlayerKernelProbe] " + method));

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
            final AtomicBoolean firstPlayPacketLogged = new AtomicBoolean();
            final Map<String, AtomicInteger> unhandledPacketTypes = new ConcurrentHashMap<>();
            final ProxyConnection secondary = new ProxyConnection(
                    new Proxy2ServerChannelInitializer(() -> new SimpleChannelInboundHandler<Packet>() {
                        @Override
                        public void channelActive(final ChannelHandlerContext ctx) throws Exception {
                            installPacketTrace(ctx.channel());
                            super.channelActive(ctx);
                            System.out.println("[PlayerKernelProbe] SECOND backend active: id="
                                    + ctx.channel().id().asShortText() + " remote=" + ctx.channel().remoteAddress());
                        }

                        @Override
                        protected void channelRead0(final ChannelHandlerContext ctx, final Packet packet) {
                            if (playPhaseArmed.get() && firstPlayPacketLogged.compareAndSet(false, true)) {
                                if (packet instanceof UnknownPacket unknown) {
                                    System.out.println("[PlayerKernelProbe] SECOND PLAY PHASE PACKET RECEIVED: UnknownPacket id=0x"
                                            + Integer.toHexString(unknown.packetId) + " bytes="
                                            + (unknown.data == null ? -1 : unknown.data.length));
                                } else {
                                    System.out.println("[PlayerKernelProbe] SECOND PLAY PHASE PACKET RECEIVED: "
                                            + packet.getClass().getName());
                                }
                            }
                            if (packet instanceof S2CLoginCompressionPacket compression) {
                                ctx.channel().attr(MCPipeline.COMPRESSION_THRESHOLD_ATTRIBUTE_KEY)
                                        .set(compression.compressionThreshold);
                                System.out.println("[PlayerKernelProbe] SECOND LOGIN COMPRESSION: threshold="
                                        + compression.compressionThreshold);
                            } else if (packet instanceof S2CLoginHelloPacket encryptionRequest) {
                                System.out.println("[PlayerKernelProbe] SECOND LOGIN REQUIRES SERVER AUTHENTICATION: "
                                        + "received encryption request; this probe is offline-mode only. "
                                        + "serverId=" + encryptionRequest.serverId);
                                ctx.close();
                            } else if (packet instanceof S2CLoginGameProfilePacket success) {
                                loginAccepted.set(true);
                                System.out.println("[PlayerKernelProbe] SECOND LOGIN SUCCESS: server accepted "
                                        + success.name + " uuid=" + success.uuid);
                                dumpViaState("SECOND_AFTER_LOGIN", secondaryConnectionRef.get());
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
                                System.out.println("[PlayerKernelProbe] SECOND CONFIG KNOWN PACKS REQUEST: count="
                                        + (knownPacks.knownPacks == null ? 0 : knownPacks.knownPacks.size()));
                                ctx.writeAndFlush(new C2SConfigSelectKnownPacksPacket(List.of()));
                            } else if (packet instanceof S2CConfigCookieRequestPacket cookieRequest) {
                                System.out.println("[PlayerKernelProbe] SECOND CONFIG COOKIE REQUEST: " + cookieRequest.key);
                                ctx.writeAndFlush(new C2SConfigCookieResponsePacket(cookieRequest.key, null));
                            } else if (packet instanceof S2CConfigKeepAlivePacket keepAlive) {
                                ctx.writeAndFlush(new C2SConfigKeepAlivePacket(keepAlive.id));
                            } else if (packet instanceof S2CConfigFinishConfigurationPacket) {
                                System.out.println("[PlayerKernelProbe] SECOND CONFIG FINISH received; acknowledging.");
                                ctx.writeAndFlush(new C2SConfigFinishConfigurationPacket()).addListener(f -> {
                                    if (f.isSuccess()) {
                                        secondaryConnectionRef.get().setP2sConnectionState(ConnectionState.PLAY);
                                        playPhaseArmed.set(true);
                                        dumpViaState("SECOND_AFTER_CONFIG", secondaryConnectionRef.get());
                                        System.out.println("[PlayerKernelProbe] SECOND CONFIG FINISH ACK SENT; registry state=PLAY; awaiting first PLAY packet.");
                                    } else {
                                        System.out.println("[PlayerKernelProbe] SECOND CONFIG FINISH ACK FAILED: " + f.cause());
                                        ctx.close();
                                    }
                                });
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
                                    packetDescription = "UnknownPacket[id=0x" + Integer.toHexString(unknown.packetId)
                                            + ",bytes=" + (unknown.data == null ? -1 : unknown.data.length) + "]";
                                } else {
                                    packetDescription = packet.getClass().getName();
                                }
                                unhandledPacketTypes.computeIfAbsent(packetDescription, ignored -> new AtomicInteger())
                                        .incrementAndGet();
                                if (firstUnknownPacketLogged.compareAndSet(false, true)) {
                                    System.out.println("[PlayerKernelProbe] SECOND UNHANDLED PACKET (first only): "
                                            + packetDescription
                                            + "; subsequent packets are counted by type without per-packet logging.");
                                }
                            }
                        }

                        @Override
                        public void channelInactive(final ChannelHandlerContext ctx) throws Exception {
                            System.out.println("[PlayerKernelProbe] SECOND login backend inactive.");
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

            System.out.println("[PlayerKernelProbe] SECOND LOGIN probe created.");
            System.out.println("[PlayerKernelProbe] secondarySharesClientChannel=" + (secondary.getC2P() == clientChannel));
            System.out.println("[PlayerKernelProbe] primarySessionAttributeUnchanged="
                    + (ProxyConnection.fromChannel(clientChannel) == primary));
            System.out.println("[PlayerKernelProbe] secondaryOfflineName=" + probeName);
            System.out.println("[PlayerKernelProbe] secondaryOfflineUuid=" + offlineUuid);
            System.out.println("[PlayerKernelProbe] Connecting second backend to " + targetAddress);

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
                        System.out.println("[PlayerKernelProbe] SECOND LOGIN CONNECT SUCCEEDED.");
                        printChannel("second proxy->server", secondBackend);
                        dumpViaState("SECOND_AFTER_CONNECT", secondary);
                        System.out.println("[PlayerKernelProbe] primarySessionAttributeUnchanged="
                                + (ProxyConnection.fromChannel(clientChannel) == primary));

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
                        System.out.println("[PlayerKernelProbe] Sending LOGIN handshake: protocol="
                                + handshake.protocolVersion + " address=" + handshake.address + ":"
                                + handshake.port + " name=" + probeName);

                        secondBackend.writeAndFlush(handshake).addListener((ChannelFutureListener) handshakeFuture -> {
                            if (!handshakeFuture.isSuccess()) {
                                System.out.println("[PlayerKernelProbe] SECOND LOGIN HANDSHAKE FAILED: "
                                        + handshakeFuture.cause());
                                secondBackend.close();
                                return;
                            }

                            secondary.setP2sConnectionState(ConnectionState.LOGIN);
                            System.out.println("[PlayerKernelProbe] SECOND LOGIN handshake accepted by Netty; "
                                    + "secondary registry state=" + ConnectionState.LOGIN);

                            secondBackend.writeAndFlush(loginHello).addListener((ChannelFutureListener) helloFuture -> {
                                if (helloFuture.isSuccess()) {
                                    System.out.println("[PlayerKernelProbe] SECOND LOGIN HELLO SENT: "
                                            + probeName + " uuid=" + offlineUuid);
                                } else {
                                    System.out.println("[PlayerKernelProbe] SECOND LOGIN HELLO FAILED: "
                                            + helloFuture.cause());
                                    secondBackend.close();
                                }
                            });
                        });

                        secondBackend.eventLoop().schedule(() -> {
                            if (secondBackend.isOpen()) {
                                System.out.println("[PlayerKernelProbe] SECOND PROBE DEADLINE; loginAccepted="
                                        + loginAccepted.get() + ", playPacketReceived=" + firstPlayPacketLogged.get()
                                        + ", unhandledPacketCount=" + unhandledPacketCount.get()
                                        + ", unknownPacketCount=" + unknownPacketCount.get()
                                        + ", unhandledByType=" + unhandledPacketTypes
                                        + "; closing secondary channel.");
                                secondBackend.close();
                            }
                        }, 20, TimeUnit.SECONDS);
                    });
        } catch (Throwable throwable) {
            System.out.println("[PlayerKernelProbe] SECOND LOGIN PROBE FAILED: " + throwable);
            throwable.printStackTrace();
        }
    }

    private static void installPacketTrace(final Channel channel) {
        try {
            String viaHandlerName = null;
            System.out.println("[PlayerKernelProbe] SECOND PIPELINE ORDER:");
            for (Map.Entry<String, ChannelHandler> entry : channel.pipeline().toMap().entrySet()) {
                final String name = entry.getKey();
                final ChannelHandler handler = entry.getValue();
                System.out.println("[PlayerKernelProbe] PIPELINE " + name + " -> " + handler.getClass().getName());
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

    private static final class PacketTraceHandler extends ChannelInboundHandlerAdapter {
        private final String label;
        private final AtomicInteger logged = new AtomicInteger();
        private PacketTraceHandler(final String label) { this.label = label; }
        @Override
        public void channelRead(final ChannelHandlerContext ctx, final Object msg) throws Exception {
            if (msg instanceof ByteBuf buffer && this.logged.getAndIncrement() < 12) {
                final int length = buffer.readableBytes();
                final int previewLength = Math.min(length, 20);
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
