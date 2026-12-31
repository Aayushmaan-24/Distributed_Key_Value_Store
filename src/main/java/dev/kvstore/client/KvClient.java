package dev.kvstore.client;

import com.google.protobuf.ByteString;
import dev.kvstore.proto.BatchRequest;
import dev.kvstore.proto.BatchResponse;
import dev.kvstore.proto.KvServiceGrpc;
import dev.kvstore.proto.Op;
import dev.kvstore.proto.OpType;
import dev.kvstore.proto.Result;
import dev.kvstore.proto.Status;
import dev.kvstore.proto.StatusRequest;
import dev.kvstore.proto.StatusResponse;
import dev.kvstore.server.Cluster;
import dev.kvstore.server.Link;
import dev.kvstore.shard.ConsistentHashRing;
import io.grpc.stub.StreamObserver;
import java.io.Closeable;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * Thread-safe client. It finds each key's shard on the hash ring, follows that shard's leader, and
 * retries through failovers until the timeout.
 *
 * <p>Concurrent calls for one shard are combined into batches: while requests are in flight, new
 * operations queue up and leave together with the next one. A lone call is sent at once.
 *
 * <p>Futures complete on a network thread, so callbacks attached to them must not block.
 */
public final class KvClient implements Closeable {
    private static final int MAX_IN_FLIGHT = 2;
    private static final int MAX_BATCH_OPS = 1024;
    private static final int MAX_BATCH_BYTES = 1 << 20;
    private static final long CALL_TIMEOUT_NANOS = TimeUnit.SECONDS.toNanos(2);
    private static final long RETRY_DELAY_MS = 50;

    /** The outcome is unknown: a write may or may not have taken effect. */
    public static final class KvTimeoutException extends RuntimeException {
        KvTimeoutException(String message) {
            super(message);
        }
    }

    private static final class Pending {
        final Op op;
        final long deadline;
        final CompletableFuture<Result> done = new CompletableFuture<>();

        Pending(Op op, long deadline) {
            this.op = op;
            this.deadline = deadline;
        }
    }

    private final class ShardQueue {
        final int shard;
        final Deque<Pending> queue = new ArrayDeque<>();
        final TreeSet<Long> unresolved = new TreeSet<>();
        long nextSeq = 1;
        int inFlight;
        int target; // position in nodeIds of the presumed leader
        boolean paused;
        int probes; // how many more nodes to try in turn before trusting a hint again

        ShardQueue(int shard) {
            this.shard = shard;
            this.target = shard % nodeIds.size();
        }

        CompletableFuture<Result> submit(OpType type, byte[] key, byte[] value) {
            Pending p;
            synchronized (this) {
                Op.Builder op = Op.newBuilder().setSeq(nextSeq++).setType(type).setKey(ByteString.copyFrom(key));
                if (value != null) {
                    op.setValue(ByteString.copyFrom(value));
                }
                p = new Pending(op.build(), System.nanoTime() + timeoutNanos);
                unresolved.add(p.op.getSeq());
                queue.add(p);
            }
            pump();
            return p.done;
        }

        void pump() {
            while (true) {
                List<Pending> batch = new ArrayList<>();
                List<Pending> expired = new ArrayList<>();
                BatchRequest.Builder request = BatchRequest.newBuilder().setShard(shard).setClientId(clientId);
                int node;
                synchronized (this) {
                    if ((paused || inFlight >= MAX_IN_FLIGHT) && !closed) {
                        return;
                    }
                    long now = System.nanoTime();
                    for (int bytes = 0; !queue.isEmpty() && batch.size() < MAX_BATCH_OPS && bytes < MAX_BATCH_BYTES; ) {
                        Pending p = queue.poll();
                        if (closed || now - p.deadline >= 0) {
                            unresolved.remove(p.op.getSeq());
                            expired.add(p);
                        } else {
                            batch.add(p);
                            request.addOps(p.op);
                            bytes += p.op.getSerializedSize();
                        }
                    }
                    if (!batch.isEmpty()) {
                        request.setAckedBelow(unresolved.first());
                        inFlight++;
                    }
                    node = nodeIds.get(target);
                }
                expired.forEach(p -> p.done.completeExceptionally(
                        new KvTimeoutException(closed ? "client closed" : "timed out waiting for shard " + shard)));
                if (!batch.isEmpty()) {
                    send(node, batch, request.build());
                } else if (expired.isEmpty()) {
                    return;
                }
            }
        }

        private void send(int node, List<Pending> batch, BatchRequest request) {
            Link link = links.get(node);
            KvServiceGrpc.newStub(link.channel()).withDeadlineAfter(CALL_TIMEOUT_NANOS, TimeUnit.NANOSECONDS)
                    .execute(request, new StreamObserver<>() {
                        private BatchResponse response;

                        @Override
                        public void onNext(BatchResponse r) {
                            response = r;
                            link.succeeded();
                        }

                        @Override
                        public void onError(Throwable t) {
                            link.failed();
                            retry(node, batch, 0);
                        }

                        @Override
                        public void onCompleted() {
                            if (response.getStatus() == Status.NOT_LEADER) {
                                retry(node, batch, response.getLeader());
                            } else {
                                finish(batch, response);
                            }
                        }
                    });
        }

        private void finish(List<Pending> batch, BatchResponse response) {
            synchronized (this) {
                probes = 0;
                batch.forEach(p -> unresolved.remove(p.op.getSeq()));
            }
            // Callbacks often submit follow-up work. Run them all first so that it leaves as one batch.
            for (int i = 0; i < batch.size(); i++) {
                if (response.getStatus() == Status.OK) {
                    batch.get(i).done.complete(response.getResults(i));
                } else {
                    batch.get(i).done.completeExceptionally(new IllegalArgumentException(response.getError()));
                }
            }
            synchronized (this) {
                inFlight--;
            }
            pump();
        }

        private void retry(int node, List<Pending> batch, int hint) {
            boolean wait = false;
            synchronized (this) {
                inFlight--;
                for (int i = batch.size() - 1; i >= 0; i--) {
                    queue.addFirst(batch.get(i));
                }
                if (nodeIds.get(target) == node) { // else another answer already moved us on
                    int hinted = nodeIds.indexOf(hint);
                    boolean useful = hinted >= 0 && hinted != target && probes == 0;
                    // Hints can be stale, even in a circle. If this one fails, ask every node.
                    probes = useful ? nodeIds.size() : Math.max(0, probes - 1);
                    target = useful ? hinted : (target + 1) % nodeIds.size();
                    wait = !useful && !paused && !closed; // no leader known: an election is probably running
                    paused |= wait;
                }
            }
            if (wait) {
                try {
                    timer.schedule(this::resume, RETRY_DELAY_MS, TimeUnit.MILLISECONDS);
                } catch (RejectedExecutionException e) {
                    resume(); // closed just now
                }
            } else {
                pump();
            }
        }

        private void resume() {
            synchronized (this) {
                paused = false;
            }
            pump();
        }
    }

    private final long clientId = ThreadLocalRandom.current().nextLong();
    private final long timeoutNanos;
    private final List<Integer> nodeIds;
    private final Map<Integer, Link> links = new HashMap<>();
    private final ConsistentHashRing ring;
    private final List<ShardQueue> shards = new ArrayList<>();
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "kv-client-timer");
        t.setDaemon(true);
        return t;
    });
    private volatile boolean closed;

    public KvClient(Cluster cluster, Duration timeout) {
        timeoutNanos = timeout.toNanos();
        nodeIds = List.copyOf(cluster.nodes().keySet());
        cluster.nodes().forEach((id, address) -> links.put(id, new Link(address)));
        ring = ConsistentHashRing.ofShards(cluster.shards());
        for (int i = 0; i < cluster.shards(); i++) {
            shards.add(new ShardQueue(i));
        }
    }

    public CompletableFuture<Void> putAsync(byte[] key, byte[] value) {
        return queueFor(key).submit(OpType.PUT, key, value).thenApply(r -> null);
    }

    public CompletableFuture<Void> deleteAsync(byte[] key) {
        return queueFor(key).submit(OpType.DELETE, key, null).thenApply(r -> null);
    }

    /** Linearizable read; completes with null if the key does not exist. */
    public CompletableFuture<byte[]> getAsync(byte[] key) {
        return queueFor(key).submit(OpType.GET, key, null)
                .thenApply(r -> r.getFound() ? r.getValue().toByteArray() : null);
    }

    public void put(byte[] key, byte[] value) {
        await(putAsync(key, value));
    }

    public void delete(byte[] key) {
        await(deleteAsync(key));
    }

    public byte[] get(byte[] key) {
        return await(getAsync(key));
    }

    private ShardQueue queueFor(byte[] key) {
        return shards.get(ring.shardFor(key));
    }

    private static <T> T await(CompletableFuture<T> f) {
        try {
            return f.join();
        } catch (CompletionException e) {
            if (e.getCause() instanceof RuntimeException r) {
                throw r;
            }
            throw e;
        }
    }

    /** What one node reports about its replicas. Throws if it does not answer. */
    public StatusResponse status(int node) {
        return KvServiceGrpc.newBlockingStub(links.get(node).channel())
                .withDeadlineAfter(1, TimeUnit.SECONDS)
                .status(StatusRequest.getDefaultInstance());
    }

    @Override
    public void close() {
        closed = true;
        timer.shutdownNow();
        links.values().forEach(Link::close);
        shards.forEach(ShardQueue::resume);
    }
}
