package dev.xd1137.playerkernelprobe;

import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.SimpleChannelInboundHandler;
import net.raphimc.netminecraft.packet.Packet;
import net.raphimc.viaproxy.ViaProxy;
import net.raphimc.viaproxy.plugins.ViaProxyPlugin;
import net.raphimc.viaproxy.plugins.events.ClientLoggedInEvent;
import net.raphimc.viaproxy.proxy.proxy2server.Proxy2ServerChannelInitializer;
import net.raphimc.viaproxy.proxy.session.ProxyConnection;

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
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
                            System.out.println("[PlayerKernelProbe] SECOND backend packet discarded (probe isolation): "
                                    + packet.getClass().getSimpleName());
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
                    + " without sending a handshake or forwarding packets.");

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

                secondBackend.eventLoop().schedule(() -> {
                    inspectSecondaryPipeline(secondBackend);
                    System.out.println("[PlayerKernelProbe] ===== DUAL CHANNEL CHECK =====");
                    System.out.println("[PlayerKernelProbe] sameClientChannel="
                            + (secondary.getC2P() == primary.getC2P()));
                    System.out.println("[PlayerKernelProbe] primaryClientOpen=" + clientChannel.isOpen());
                    System.out.println("[PlayerKernelProbe] primaryBackendOpen=" + primaryBackend.isOpen());
                    System.out.println("[PlayerKernelProbe] secondaryBackendOpen=" + secondBackend.isOpen());
                    System.out.println("[PlayerKernelProbe] primarySessionAttributeUnchanged="
                            + (ProxyConnection.fromChannel(clientChannel) == primary));
                    System.out.println("[PlayerKernelProbe] =============================");
                    secondBackend.close();
                }, 5, TimeUnit.SECONDS);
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
            final Class<?> pipelineClass = Class.forName("net.raphimc.netminecraft.netty.MCPipeline");
            final Field registryKeyField = pipelineClass.getField("PACKET_REGISTRY_ATTRIBUTE_KEY");
            final Object registryKey = registryKeyField.get(null);
            final Object registry = channel.attr((io.netty.util.AttributeKey) registryKey).get();
            if (registry == null) {
                System.out.println("[PlayerKernelProbe] secondaryPacketRegistry=null");
            } else {
                System.out.println("[PlayerKernelProbe] secondaryPacketRegistry="
                        + registry.getClass().getName());
                Arrays.stream(registry.getClass().getMethods())
                        .filter(method -> method.getName().matches(
                                "getState|setState|getPacketId|getPacketClass|getProtocolVersion|registerPacket"))
                        .sorted(Comparator.comparing(Method::getName))
                        .forEach(method -> System.out.println("[PlayerKernelProbe] registryAPI=" + method));
            }
        } catch (Throwable throwable) {
            System.out.println("[PlayerKernelProbe] packet registry inspection failed: " + throwable);
        }
        System.out.println("[PlayerKernelProbe] =============================");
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
