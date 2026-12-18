package dev.xd1137.playerkernelprobe;

import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.SimpleChannelInboundHandler;
import net.raphimc.netminecraft.constants.ConnectionState;
import net.raphimc.netminecraft.constants.IntendedState;
import net.raphimc.netminecraft.packet.Packet;
import net.raphimc.netminecraft.packet.impl.handshaking.C2SHandshakingClientIntentionPacket;
import net.raphimc.netminecraft.packet.impl.status.C2SStatusPingRequestPacket;
import net.raphimc.netminecraft.packet.impl.status.C2SStatusRequestPacket;
import net.raphimc.netminecraft.packet.impl.status.S2CStatusPongResponsePacket;
import net.raphimc.netminecraft.packet.impl.status.S2CStatusResponsePacket;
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
import java.util.Arrays;
import java.util.Comparator;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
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

        System.out.println("[PlayerKernelProbe] ===== SESSION SNAPSHOT =====");
        System.out.println("[PlayerKernelProbe] ProxyConnection=" + connection.getClass().getName());
        printChannel("client->proxy", clientChannel);
        printChannel("proxy->server", backendChannel);
        System.out.println("[PlayerKernelProbe] channelsAreDistinct="
                + (clientChannel != null && backendChannel != null && clientChannel != backendChannel));
        System.out.println("[PlayerKernelProbe] sameClientChannelStillOpen="
                + (clientChannel != null && clientChannel.isOpen()));
        System.out.println("[PlayerKernelProbe] backendChannelOpen="
                + (backendChannel != null && backendChannel.isOpen()));

        System.out.println("[PlayerKernelProbe] ===== CONSTRUCTOR API =====");
        for (Constructor<?> constructor : ProxyConnection.class.getConstructors()) {
            System.out.println("[PlayerKernelProbe] " + constructor);
        }

        System.out.println("[PlayerKernelProbe] ===== CONNECTION API =====");
        Arrays.stream(ProxyConnection.class.getMethods())
                .filter(method -> method.getName().matches(
                        "initialize|connectToServer|getC2P|getChannel|getUserConnection|setUserConnection|getClientVersion|getServerVersion|setClientVersion"))
                .sorted(Comparator.comparing(Method::getName))
                .forEach(method -> System.out.println("[PlayerKernelProbe] " + method));

        System.out.println("[PlayerKernelProbe] ===== RESULT =====");
        if (clientChannel != null && backendChannel != null && clientChannel != backendChannel) {
            System.out.println("[PlayerKernelProbe] PASS: ViaProxy already models client and backend as separate channels.");
            System.out.println("[PlayerKernelProbe] NEXT: starting an isolated second-backend probe.");
            startSecondBackendProbe(connection);
        } else {
            System.out.println("[PlayerKernelProbe] INCONCLUSIVE: expected two live channels were not both available at ClientLoggedInEvent.");
        }
        System.out.println("[PlayerKernelProbe] =============================");
    }

    private void startSecondBackendProbe(final ProxyConnection primary) {
        if (!this.secondProbeStarted.compareAndSet(false, true)) {
            System.out.println("[PlayerKernelProbe] Second-backend probe already started; skipping duplicate event.");
            return;
        }

        final Channel clientChannel = primary.getC2P();
        final Channel primaryBackend = primary.getChannel();
        final SocketAddress targetAddress = primaryBackend.remoteAddress();

        if (targetAddress == null || primary.getClientVersion() == null || primary.getServerVersion() == null) {
            System.out.println("[PlayerKernelProbe] SECOND PROBE ABORTED: primary connection metadata is incomplete.");
            return;
        }

        try {
            /*
             * setClientVersion() also replaces the packet registry on the shared client channel.
             * This second session must not mutate the primary client's packet registry, so copy
             * only the private version field for this isolated experiment.
             */
            final ProxyConnection secondary = new ProxyConnection(
                    new Proxy2ServerChannelInitializer(() -> new SimpleChannelInboundHandler<Packet>() {
                        @Override
                        public void channelActive(final ChannelHandlerContext ctx) throws Exception {
                            super.channelActive(ctx);
                            System.out.println("[PlayerKernelProbe] SECOND backend active: id="
                                    + ctx.channel().id().asShortText()
                                    + " remote=" + ctx.channel().remoteAddress());
                        }

                        @Override
                        protected void channelRead0(final ChannelHandlerContext ctx, final Packet packet) {
                            if (packet instanceof S2CStatusResponsePacket response) {
                                System.out.println("[PlayerKernelProbe] SECOND STATUS RESPONSE: " + response.statusJson);
                                final long pingStartedAt = System.currentTimeMillis();
                                ctx.writeAndFlush(new C2SStatusPingRequestPacket(pingStartedAt))
                                        .addListener((ChannelFutureListener) pingFuture -> {
                                            if (pingFuture.isSuccess()) {
                                                System.out.println("[PlayerKernelProbe] SECOND STATUS PING SENT.");
                                            } else {
                                                System.out.println("[PlayerKernelProbe] SECOND STATUS PING FAILED: "
                                                        + pingFuture.cause());
                                                ctx.close();
                                            }
                                        });
                            } else if (packet instanceof S2CStatusPongResponsePacket pong) {
                                System.out.println("[PlayerKernelProbe] SECOND STATUS PONG RECEIVED: echoed="
                                        + pong.startTime + " rttMs="
                                        + (System.currentTimeMillis() - pong.startTime));
                                ctx.close();
                            } else {
                                System.out.println("[PlayerKernelProbe] SECOND unexpected packet: "
                                        + packet.getClass().getName());
                            }
                        }

                        @Override
                        public void channelInactive(final ChannelHandlerContext ctx) throws Exception {
                            System.out.println("[PlayerKernelProbe] SECOND backend inactive.");
                            super.channelInactive(ctx);
                        }

                        @Override
                        public void exceptionCaught(final ChannelHandlerContext ctx, final Throwable cause) {
                            System.out.println("[PlayerKernelProbe] SECOND backend handler error: " + cause);
                            ctx.close();
                        }
                    }),
                    clientChannel
            );

            final Field clientVersionField = ProxyConnection.class.getDeclaredField("clientVersion");
            clientVersionField.setAccessible(true);
            clientVersionField.set(secondary, primary.getClientVersion());

            System.out.println("[PlayerKernelProbe] SECOND probe created.");
            System.out.println("[PlayerKernelProbe] secondarySharesClientChannel="
                    + (secondary.getC2P() == clientChannel));
            System.out.println("[PlayerKernelProbe] primaryClientSessionStillOwnsChannel="
                    + (ProxyConnection.fromChannel(clientChannel) == primary));
            System.out.println("[PlayerKernelProbe] Connecting a second backend TCP channel to " + targetAddress
                    + " for an isolated STATUS handshake round-trip.");

            clientChannel.closeFuture().addListener(ignored -> {
                final Channel secondChannel = secondary.getChannel();
                if (secondChannel != null) {
                    secondChannel.close();
                }
            });

            secondary.connectToServer(targetAddress, primary.getServerVersion()).addListener((ChannelFutureListener) future -> {
                if (!future.isSuccess()) {
                    System.out.println("[PlayerKernelProbe] SECOND CONNECT FAILED: " + future.cause());
                    return;
                }

                final Channel secondBackend = future.channel();
                System.out.println("[PlayerKernelProbe] SECOND CONNECT SUCCEEDED.");
                printChannel("second-proxy->server", secondBackend);
                System.out.println("[PlayerKernelProbe] primaryClientSessionStillOwnsChannel="
                        + (ProxyConnection.fromChannel(clientChannel) == primary));

                inspectSecondaryPipeline(secondBackend);
                final Object registry = getSecondaryPacketRegistry(secondBackend);
                if (registry != null) {
                    try {
                        final Method getState = registry.getClass().getMethod("getConnectionState");
                        final Method getProtocolVersion = registry.getClass().getMethod("getProtocolVersion");
                        System.out.println("[PlayerKernelProbe] secondaryInitialState=" + getState.invoke(registry));
                        System.out.println("[PlayerKernelProbe] secondaryProtocolVersion="
                                + getProtocolVersion.invoke(registry));
                    } catch (Throwable throwable) {
                        System.out.println("[PlayerKernelProbe] registry state inspection failed: " + throwable);
                    }
                }

                System.out.println("[PlayerKernelProbe] ===== DUAL CHANNEL CHECK =====");
                System.out.println("[PlayerKernelProbe] sameClientChannel="
                        + (secondary.getC2P() == primary.getC2P()));
                System.out.println("[PlayerKernelProbe] primaryClientOpen=" + clientChannel.isOpen());
                System.out.println("[PlayerKernelProbe] primaryBackendOpen=" + primaryBackend.isOpen());
                System.out.println("[PlayerKernelProbe] secondaryBackendOpen=" + secondBackend.isOpen());
                System.out.println("[PlayerKernelProbe] primarySessionAttributeUnchanged="
                        + (ProxyConnection.fromChannel(clientChannel) == primary));
                System.out.println("[PlayerKernelProbe] =============================");

                if (!(targetAddress instanceof InetSocketAddress backendAddress)) {
                    System.out.println("[PlayerKernelProbe] STATUS PROBE ABORTED: backend address is not InetSocketAddress.");
                    secondBackend.close();
                    return;
                }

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
                                IntendedState.STATUS
                        );
                System.out.println("[PlayerKernelProbe] Sending isolated STATUS handshake: protocol="
                        + handshake.protocolVersion + " address=" + handshake.address + ":" + handshake.port
                        + " intendedState=" + handshake.intendedState);

                secondBackend.writeAndFlush(handshake).addListener((ChannelFutureListener) handshakeFuture -> {
                    if (!handshakeFuture.isSuccess()) {
                        System.out.println("[PlayerKernelProbe] SECOND HANDSHAKE WRITE FAILED: "
                                + handshakeFuture.cause());
                        secondBackend.close();
                        return;
                    }

                    secondary.setP2sConnectionState(ConnectionState.STATUS);
                    System.out.println("[PlayerKernelProbe] SECOND HANDSHAKE WRITE SUCCEEDED; registry state="
                            + ConnectionState.STATUS);

                    secondBackend.writeAndFlush(new C2SStatusRequestPacket())
                            .addListener((ChannelFutureListener) statusFuture -> {
                                if (statusFuture.isSuccess()) {
                                    System.out.println("[PlayerKernelProbe] SECOND STATUS REQUEST SENT.");
                                } else {
                                    System.out.println("[PlayerKernelProbe] SECOND STATUS REQUEST FAILED: "
                                            + statusFuture.cause());
                                    secondBackend.close();
                                }
                            });
                });

                secondBackend.eventLoop().schedule(() -> {
                    if (secondBackend.isOpen()) {
                        System.out.println("[PlayerKernelProbe] SECOND STATUS PROBE TIMEOUT; closing secondary channel.");
                        secondBackend.close();
                    }
                }, 15, TimeUnit.SECONDS);
            });
        } catch (Throwable throwable) {
            System.out.println("[PlayerKernelProbe] SECOND PROBE FAILED: " + throwable);
            throwable.printStackTrace();
        }
    }

    private static void inspectSecondaryPipeline(final Channel channel) {
        System.out.println("[PlayerKernelProbe] ===== SECONDARY PIPELINE =====");
        for (String name : channel.pipeline().names()) {
            final io.netty.channel.ChannelHandler handler = channel.pipeline().get(name);
            System.out.println("[PlayerKernelProbe] pipeline[" + name + "]="
                    + (handler == null ? "null" : handler.getClass().getName()));
        }

        try {
            final Object registry = getSecondaryPacketRegistry(channel);
            if (registry == null) {
                System.out.println("[PlayerKernelProbe] secondaryPacketRegistry=null");
            } else {
                System.out.println("[PlayerKernelProbe] secondaryPacketRegistry="
                        + registry.getClass().getName());
                Arrays.stream(registry.getClass().getMethods())
                         .sorted(Comparator.comparing(Method::getName))
                        .forEach(method -> System.out.println("[PlayerKernelProbe] registryAPI=" + method));
            }
        } catch (Throwable throwable) {
            System.out.println("[PlayerKernelProbe] packet registry inspection failed: " + throwable);
        }
        System.out.println("[PlayerKernelProbe] =============================");
    }

    private static Object getSecondaryPacketRegistry(final Channel channel) {
        try {
            final Class<?> pipelineClass = Class.forName("net.raphimc.netminecraft.constants.MCPipeline");
            final Field registryKeyField = pipelineClass.getField("PACKET_REGISTRY_ATTRIBUTE_KEY");
            final Object registryKey = registryKeyField.get(null);
            return channel.attr((io.netty.util.AttributeKey) registryKey).get();
        } catch (ReflectiveOperationException exception) {
            throw new IllegalStateException("Could not access the secondary packet registry", exception);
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
