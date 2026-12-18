package dev.xd1137.playerkernelprobe;

import io.netty.channel.Channel;
import net.raphimc.viaproxy.ViaProxy;
import net.raphimc.viaproxy.plugins.ViaProxyPlugin;
import net.raphimc.viaproxy.plugins.events.ClientLoggedInEvent;
import net.raphimc.viaproxy.proxy.session.ProxyConnection;

import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.Comparator;
import java.util.function.Consumer;

public final class PlayerKernelProbe extends ViaProxyPlugin {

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
            System.out.println("[PlayerKernelProbe] NEXT: test a second ProxyConnection bound to the same client channel.");
        } else {
            System.out.println("[PlayerKernelProbe] INCONCLUSIVE: expected two live channels were not both available at ClientLoggedInEvent.");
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
