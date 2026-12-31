package dev.kvstore.server;

import dev.kvstore.proto.AppendRequest;
import dev.kvstore.proto.AppendResponse;
import dev.kvstore.proto.RaftServiceGrpc;
import dev.kvstore.proto.SnapshotChunk;
import dev.kvstore.proto.SnapshotResponse;
import dev.kvstore.proto.VoteRequest;
import dev.kvstore.proto.VoteResponse;
import dev.kvstore.raft.Transport;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.io.Closeable;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/** Node-to-node calls over gRPC. One connection per peer, shared by all shards. */
final class GrpcTransport implements Transport, Closeable {
    private static final long CALL_TIMEOUT_MS = 1000;
    private static final long SNAPSHOT_TIMEOUT_MS = 10_000;

    private final Map<Integer, Link> links = new HashMap<>();

    GrpcTransport(Cluster cluster, int self) {
        cluster.nodes().forEach((id, address) -> {
            if (id != self) {
                links.put(id, new Link(address));
            }
        });
    }

    private RaftServiceGrpc.RaftServiceStub stub(int peer, long timeoutMs) {
        return RaftServiceGrpc.newStub(links.get(peer).channel()).withDeadlineAfter(timeoutMs, TimeUnit.MILLISECONDS);
    }

    @Override
    public void requestVote(int peer, VoteRequest r, Consumer<VoteResponse> callback) {
        stub(peer, CALL_TIMEOUT_MS).requestVote(r.toBuilder().setTo(peer).build(), observer(peer, callback));
    }

    @Override
    public void appendEntries(int peer, AppendRequest r, Consumer<AppendResponse> callback) {
        stub(peer, CALL_TIMEOUT_MS).appendEntries(r.toBuilder().setTo(peer).build(), observer(peer, callback));
    }

    @Override
    public void installSnapshot(int peer, SnapshotChunk c, Consumer<SnapshotResponse> callback) {
        stub(peer, SNAPSHOT_TIMEOUT_MS).installSnapshot(c.toBuilder().setTo(peer).build(), observer(peer, callback));
    }

    private <T> StreamObserver<T> observer(int peer, Consumer<T> callback) {
        return new StreamObserver<>() {
            @Override
            public void onNext(T value) {
                links.get(peer).succeeded();
                callback.accept(value);
            }

            @Override
            public void onError(Throwable t) {
                if (Status.fromThrowable(t).getCode() == Status.Code.FAILED_PRECONDITION) {
                    links.get(peer).reconnect(); // another node has this address now
                } else {
                    links.get(peer).failed();
                }
                callback.accept(null);
            }

            @Override
            public void onCompleted() {}
        };
    }

    @Override
    public void close() {
        links.values().forEach(Link::close);
    }
}
