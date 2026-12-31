package dev.kvstore.raft;

import dev.kvstore.proto.AppendRequest;
import dev.kvstore.proto.AppendResponse;
import dev.kvstore.proto.SnapshotChunk;
import dev.kvstore.proto.SnapshotResponse;
import dev.kvstore.proto.VoteRequest;
import dev.kvstore.proto.VoteResponse;
import java.util.function.Consumer;

/** Sends messages to peers. Each callback runs once, with null if there was no answer. */
public interface Transport {
    void requestVote(int peer, VoteRequest request, Consumer<VoteResponse> callback);

    void appendEntries(int peer, AppendRequest request, Consumer<AppendResponse> callback);

    void installSnapshot(int peer, SnapshotChunk chunk, Consumer<SnapshotResponse> callback);
}
