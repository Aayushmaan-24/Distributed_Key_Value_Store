package dev.kvstore.server;

import io.grpc.Channel;
import io.grpc.ConnectivityState;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import java.io.Closeable;
import java.security.Security;
import java.util.concurrent.TimeUnit;

/**
 * A connection to one node that recovers quickly when the node comes back, even at a new address.
 *
 * <p>Left alone, gRPC backs off for up to two minutes and waits 20 s for a connection attempt to an
 * address that no longer exists. A restarted replica should not have to wait that long.
 */
public final class Link implements Closeable {
    static final int MAX_MESSAGE_BYTES = 16 << 20;
    private static final long RECONNECT_NANOS = TimeUnit.SECONDS.toNanos(1);
    private static final long SILENCE_NANOS = TimeUnit.SECONDS.toNanos(5);

    static {
        // The JVM remembers names for 30 s and failed lookups for 10 s; restarted containers change address.
        Security.setProperty("networkaddress.cache.ttl", "1");
        Security.setProperty("networkaddress.cache.negative.ttl", "0");
    }

    private final ManagedChannel channel;
    private volatile long lastSuccess = System.nanoTime();
    private long lastReconnect = System.nanoTime();

    public Link(String address) {
        channel = Grpc.newChannelBuilder(address, InsecureChannelCredentials.create())
                .directExecutor() // callbacks only hand over to another thread
                .maxInboundMessageSize(MAX_MESSAGE_BYTES)
                .build();
    }

    public Channel channel() {
        return channel;
    }

    public void succeeded() {
        lastSuccess = System.nanoTime();
    }

    /** A call got no answer. Starts over unless there is a connection that worked just now. */
    public void failed() {
        if (channel.getState(false) != ConnectivityState.READY || System.nanoTime() - lastSuccess > SILENCE_NANOS) {
            reconnect();
        }
    }

    /** Drops the connection, or the attempt at one. The next call looks the name up again. */
    synchronized void reconnect() {
        long now = System.nanoTime();
        if (now - lastReconnect > RECONNECT_NANOS) {
            lastReconnect = now;
            channel.enterIdle();
        }
    }

    @Override
    public void close() {
        channel.shutdownNow();
    }
}
