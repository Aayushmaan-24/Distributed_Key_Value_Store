package dev.kvstore.server;

import dev.kvstore.raft.RaftConfig;
import dev.kvstore.storage.LsmStore;
import java.util.function.UnaryOperator;

/**
 * Tuning knobs.
 *
 * @param fsync turning this off trades durability across power cuts for speed
 * @param raft adjusts the default timing and batching of each group
 */
public record ServerOptions(LsmStore.Options storage, long walSegmentBytes, boolean fsync,
                            UnaryOperator<RaftConfig> raft) {
    public static final ServerOptions DEFAULT =
            new ServerOptions(LsmStore.Options.DEFAULT, 16 << 20, true, UnaryOperator.identity());
}
