package dev.kvstore.server;

import com.google.protobuf.ByteString;
import dev.kvstore.proto.AppendRequest;
import dev.kvstore.proto.AppendResponse;
import dev.kvstore.proto.BatchRequest;
import dev.kvstore.proto.BatchResponse;
import dev.kvstore.proto.KvServiceGrpc;
import dev.kvstore.proto.Op;
import dev.kvstore.proto.OpType;
import dev.kvstore.proto.RaftServiceGrpc;
import dev.kvstore.proto.Result;
import dev.kvstore.proto.SnapshotChunk;
import dev.kvstore.proto.SnapshotResponse;
import dev.kvstore.proto.Status;
import dev.kvstore.proto.StatusRequest;
import dev.kvstore.proto.StatusResponse;
import dev.kvstore.proto.VoteRequest;
import dev.kvstore.proto.VoteResponse;
import dev.kvstore.proto.WriteBatch;
import dev.kvstore.raft.NotLeaderException;
import dev.kvstore.raft.RaftConfig;
import dev.kvstore.raft.RaftNode;
import dev.kvstore.shard.ConsistentHashRing;
import dev.kvstore.storage.LsmStore;
import io.grpc.Grpc;
import io.grpc.InsecureServerCredentials;
import io.grpc.Server;
import io.grpc.stub.StreamObserver;
import java.io.Closeable;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Function;

/** One node: a replica of every shard, and the gRPC endpoint in front of them. */
public final class KvServer implements Closeable {
    public static final int MAX_KEY_BYTES = 4 << 10;
    public static final int MAX_VALUE_BYTES = 1 << 20;

    private static final class Shard {
        final LsmStore store;
        final RaftNode raft;

        Shard(LsmStore store, RaftNode raft) {
            this.store = store;
            this.raft = raft;
        }
    }

    private final int nodeId;
    private final ConsistentHashRing ring;
    private final List<Shard> shards = new ArrayList<>();
    private final GrpcTransport transport;
    private final ExecutorService readers = Executors.newFixedThreadPool(
            Math.max(2, Runtime.getRuntime().availableProcessors()), r -> {
                Thread t = new Thread(r, "kv-reader");
                t.setDaemon(true);
                return t;
            });
    private final Server server;

    public KvServer(int nodeId, Cluster cluster, Path dataDir, ServerOptions options, Consumer<Throwable> onFatal)
            throws IOException {
        this.nodeId = nodeId;
        ring = ConsistentHashRing.ofShards(cluster.shards());
        transport = new GrpcTransport(cluster, nodeId);
        List<Integer> ids = new ArrayList<>(cluster.nodes().keySet());
        List<Integer> peers = ids.stream().filter(id -> id != nodeId).toList();
        for (int g = 0; g < cluster.shards(); g++) {
            Path dir = dataDir.resolve("shard-" + g);
            LsmStore store = new LsmStore(dir.resolve("lsm"), options.storage());
            boolean preferred = ids.get(g % ids.size()) == nodeId;
            RaftConfig config = options.raft().apply(RaftConfig.defaults(g, nodeId, peers, preferred));
            shards.add(new Shard(store, new RaftNode(config, dir, options.walSegmentBytes(), options.fsync(),
                    new KvStateMachine(store), transport, onFatal)));
        }
        server = Grpc.newServerBuilderForPort(cluster.port(nodeId), InsecureServerCredentials.create())
                .directExecutor() // handlers never block: they queue work for the shard's thread
                .maxInboundMessageSize(Link.MAX_MESSAGE_BYTES)
                .addService(new RaftEndpoint())
                .addService(new KvEndpoint())
                .build()
                .start();
        shards.forEach(s -> s.raft.start());
    }

    private static <T> void answer(StreamObserver<T> out, CompletableFuture<T> result) {
        result.whenComplete((value, error) -> {
            try {
                if (error != null) {
                    out.onError(io.grpc.Status.UNAVAILABLE.withDescription(String.valueOf(error.getMessage()))
                            .asRuntimeException());
                } else {
                    out.onNext(value);
                    out.onCompleted();
                }
            } catch (IllegalStateException | io.grpc.StatusRuntimeException e) {
                // the caller gave up first
            }
        });
    }

    private final class RaftEndpoint extends RaftServiceGrpc.RaftServiceImplBase {
        private <T> void route(int to, int group, StreamObserver<T> out, Function<RaftNode, CompletableFuture<T>> call) {
            if (to != nodeId) {
                out.onError(io.grpc.Status.FAILED_PRECONDITION
                        .withDescription("this is node " + nodeId + ", not " + to).asRuntimeException());
                return;
            }
            answer(out, group < shards.size() ? call.apply(shards.get(group).raft)
                    : CompletableFuture.failedFuture(new IllegalArgumentException("no such shard: " + group)));
        }

        @Override
        public void requestVote(VoteRequest r, StreamObserver<VoteResponse> out) {
            route(r.getTo(), r.getGroup(), out, n -> n.onVote(r));
        }

        @Override
        public void appendEntries(AppendRequest r, StreamObserver<AppendResponse> out) {
            route(r.getTo(), r.getGroup(), out, n -> n.onAppend(r));
        }

        @Override
        public void installSnapshot(SnapshotChunk r, StreamObserver<SnapshotResponse> out) {
            route(r.getTo(), r.getGroup(), out, n -> n.onSnapshot(r));
        }
    }

    private final class KvEndpoint extends KvServiceGrpc.KvServiceImplBase {
        @Override
        public void execute(BatchRequest r, StreamObserver<BatchResponse> out) {
            String problem = validate(r);
            if (problem != null) {
                answer(out, CompletableFuture.completedFuture(
                        BatchResponse.newBuilder().setStatus(Status.INVALID).setError(problem).build()));
                return;
            }
            Shard shard = shards.get(r.getShard());
            WriteBatch.Builder writes = WriteBatch.newBuilder()
                    .setClientId(r.getClientId()).setAckedBelow(r.getAckedBelow());
            r.getOpsList().stream().filter(op -> op.getType() != OpType.GET).forEach(writes::addOps);
            boolean hasReads = writes.getOpsCount() < r.getOpsCount();

            CompletableFuture<Void> written = writes.getOpsCount() == 0 ? CompletableFuture.completedFuture(null)
                    : shard.raft.propose(writes.build().toByteString());
            CompletableFuture<BatchResponse> response = hasReads
                    ? shard.raft.readBarrier().thenCombineAsync(written, (a, b) -> collect(shard, r), readers)
                    : written.thenApply(v -> collect(shard, r));
            answer(out, response.exceptionally(e -> {
                Throwable cause = e instanceof CompletionException ? e.getCause() : e;
                if (cause instanceof NotLeaderException n) {
                    return BatchResponse.newBuilder().setStatus(Status.NOT_LEADER).setLeader(n.leader()).build();
                }
                throw new CompletionException(cause);
            }));
        }

        private String validate(BatchRequest r) {
            if (r.getShard() >= shards.size()) {
                return "no such shard: " + r.getShard();
            }
            for (Op op : r.getOpsList()) {
                if (op.getKey().isEmpty() || op.getKey().size() > MAX_KEY_BYTES
                        || op.getValue().size() > MAX_VALUE_BYTES || op.getType() == OpType.UNRECOGNIZED) {
                    return "bad operation: a key needs 1 to " + MAX_KEY_BYTES + " bytes, a value at most "
                            + MAX_VALUE_BYTES;
                }
                if (ring.shardFor(op.getKey().toByteArray()) != r.getShard()) {
                    return "key does not belong to shard " + r.getShard() + ": is the shard count the same everywhere?";
                }
            }
            return null;
        }

        private BatchResponse collect(Shard shard, BatchRequest r) {
            BatchResponse.Builder b = BatchResponse.newBuilder();
            try {
                for (Op op : r.getOpsList()) {
                    byte[] v = op.getType() == OpType.GET ? shard.store.get(op.getKey().toByteArray()) : null;
                    b.addResults(v == null ? Result.getDefaultInstance()
                            : Result.newBuilder().setFound(true).setValue(ByteString.copyFrom(v)).build());
                }
            } catch (IOException e) {
                throw new CompletionException(e);
            }
            return b.build();
        }

        @Override
        public void status(StatusRequest r, StreamObserver<StatusResponse> out) {
            StatusResponse.Builder b = StatusResponse.newBuilder().setNode(nodeId);
            shards.forEach(s -> b.addGroups(s.raft.status()));
            out.onNext(b.build());
            out.onCompleted();
        }
    }

    public void awaitTermination() throws InterruptedException {
        server.awaitTermination();
    }

    @Override
    public void close() {
        server.shutdownNow();
        try {
            server.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        transport.close();
        readers.shutdown();
        try {
            readers.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        shards.forEach(s -> s.raft.close());
    }
}
