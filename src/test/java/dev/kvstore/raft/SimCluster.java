package dev.kvstore.raft;

import com.google.protobuf.ByteString;
import dev.kvstore.proto.AppendRequest;
import dev.kvstore.proto.AppendResponse;
import dev.kvstore.proto.GroupStatus;
import dev.kvstore.proto.Op;
import dev.kvstore.proto.OpType;
import dev.kvstore.proto.SnapshotChunk;
import dev.kvstore.proto.SnapshotResponse;
import dev.kvstore.proto.VoteRequest;
import dev.kvstore.proto.VoteResponse;
import dev.kvstore.proto.WriteBatch;
import dev.kvstore.server.KvStateMachine;
import dev.kvstore.storage.LsmStore;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.IntStream;

/**
 * One real Raft group with real files, joined by a fake network that can delay, drop and block
 * messages. Nodes can lose power, which discards everything they had not synced.
 */
final class SimCluster implements AutoCloseable {
    static final class Member {
        final RaftNode raft;
        final LsmStore store;

        Member(RaftNode raft, LsmStore store) {
            this.raft = raft;
            this.store = store;
        }
    }

    final List<Integer> ids;
    final Map<Integer, Member> members = new ConcurrentHashMap<>();
    final AtomicReference<Throwable> fatal = new AtomicReference<>();
    private final Set<Integer> isolated = ConcurrentHashMap.newKeySet();
    private final ScheduledExecutorService network = Executors.newScheduledThreadPool(2);
    private final Random random = new Random(7);
    private final Path dir;
    private final LsmStore.Options storage;
    private final long trailing;
    volatile int dropPercent;
    volatile int maxDelayMs;

    SimCluster(Path dir, int size, LsmStore.Options storage, long trailing) throws IOException {
        this.dir = dir;
        this.storage = storage;
        this.trailing = trailing;
        ids = IntStream.rangeClosed(1, size).boxed().toList();
        for (int id : ids) {
            start(id);
        }
    }

    void start(int id) throws IOException {
        Path home = dir.resolve("node-" + id);
        LsmStore store = new LsmStore(home.resolve("lsm"), storage);
        List<Integer> peers = ids.stream().filter(p -> p != id).toList();
        RaftConfig config = new RaftConfig(0, id, peers, 20, 150, 300, false, 64 << 10, trailing, 4 << 10);
        RaftNode raft = new RaftNode(config, home, 4 << 10, true, new KvStateMachine(store), new Net(id),
                t -> fatal.compareAndSet(null, t));
        members.put(id, new Member(raft, store));
        raft.start();
    }

    void powerCut(int id) {
        byte[] torn = new byte[random.nextInt(50)];
        random.nextBytes(torn);
        members.remove(id).raft.powerCut(torn);
    }

    void isolate(int id) {
        isolated.add(id);
    }

    void heal() {
        isolated.clear();
    }

    private final class Net implements Transport {
        private final int from;

        Net(int from) {
            this.from = from;
        }

        private <T> void call(int to, Function<RaftNode, CompletableFuture<T>> rpc, Consumer<T> callback) {
            network.schedule(() -> {
                Member target = members.get(to);
                if (target == null || lost(to)) {
                    network.schedule(() -> callback.accept(null), 30, TimeUnit.MILLISECONDS);
                    return;
                }
                rpc.apply(target.raft).whenComplete((value, error) -> network.schedule(
                        () -> callback.accept(error != null || lost(to) ? null : value), delay(), TimeUnit.MICROSECONDS));
            }, delay(), TimeUnit.MICROSECONDS);
        }

        private long delay() {
            return maxDelayMs == 0 ? 0 : random.nextInt(maxDelayMs * 1000);
        }

        private boolean lost(int to) {
            return isolated.contains(from) || isolated.contains(to) || random.nextInt(100) < dropPercent;
        }

        @Override
        public void requestVote(int peer, VoteRequest r, Consumer<VoteResponse> cb) {
            call(peer, n -> n.onVote(r), cb);
        }

        @Override
        public void appendEntries(int peer, AppendRequest r, Consumer<AppendResponse> cb) {
            call(peer, n -> n.onAppend(r), cb);
        }

        @Override
        public void installSnapshot(int peer, SnapshotChunk c, Consumer<SnapshotResponse> cb) {
            call(peer, n -> n.onSnapshot(c), cb);
        }
    }

    // ---- helpers ----

    /** Id of the leader with the highest term, or 0. */
    int leader() {
        int best = 0;
        long term = -1;
        for (Map.Entry<Integer, Member> e : members.entrySet()) {
            GroupStatus s = e.getValue().raft.status();
            if (s.getRole().equals("LEADER") && s.getTerm() > term && !isolated.contains(e.getKey())) {
                best = e.getKey();
                term = s.getTerm();
            }
        }
        return best;
    }

    int awaitLeader() {
        await("a leader", () -> leader() != 0);
        return leader();
    }

    static void await(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + 30_000_000_000L;
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting for " + what);
            }
            sleep(5);
        }
    }

    static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    static ByteString put(long client, long seq, String key, String value) {
        return WriteBatch.newBuilder().setClientId(client).setAckedBelow(seq).addOps(Op.newBuilder().setSeq(seq)
                .setType(OpType.PUT).setKey(ByteString.copyFromUtf8(key)).setValue(ByteString.copyFromUtf8(value)))
                .build().toByteString();
    }

    /** Writes through whoever leads, retrying with the same sequence number until acknowledged. */
    void put(long seq, String key, String value) {
        attempt(put(1, seq, key, value), 30_000);
    }

    boolean attempt(ByteString data, long timeoutMs) {
        long deadline = System.nanoTime() + timeoutMs * 1_000_000;
        while (System.nanoTime() < deadline) {
            Member m = members.get(leader());
            if (m != null) {
                try {
                    m.raft.propose(data).get(500, TimeUnit.MILLISECONDS);
                    return true;
                } catch (Exception e) {
                    // try again, perhaps with another leader
                }
            }
            sleep(5);
        }
        return false;
    }

    /** Linearizable read. */
    String get(String key) {
        long deadline = System.nanoTime() + 30_000_000_000L;
        while (System.nanoTime() < deadline) {
            Member m = members.get(leader());
            if (m != null) {
                try {
                    m.raft.readBarrier().get(500, TimeUnit.MILLISECONDS);
                    return local(m, key);
                } catch (Exception e) {
                    // try again
                }
            }
            sleep(5);
        }
        throw new AssertionError("read timed out");
    }

    static String local(Member m, String key) {
        try {
            byte[] v = m.store.get(key.getBytes(StandardCharsets.UTF_8));
            return v == null ? null : new String(v, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    void awaitConverged() {
        await("replicas to converge", () -> members.size() == ids.size() && leader() != 0
                && members.values().stream().map(m -> m.raft.status().getAppliedIndex()).distinct().count() == 1
                && members.get(leader()).raft.status().getAppliedIndex()
                        == members.get(leader()).raft.status().getLastIndex());
    }

    @Override
    public void close() {
        members.values().forEach(m -> m.raft.close());
        network.shutdownNow();
        if (fatal.get() != null) {
            throw new AssertionError("a node stopped itself", fatal.get());
        }
    }
}
