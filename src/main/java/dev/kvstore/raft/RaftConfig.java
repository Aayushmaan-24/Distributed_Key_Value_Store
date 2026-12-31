package dev.kvstore.raft;

import java.util.List;

/**
 * Settings of one Raft group member.
 *
 * @param peers the other members
 * @param preferredLeader this node tries first when the cluster starts, to spread leaders out
 * @param trailingEntries how much log to keep after a flush, so a slow follower can still catch up from it
 */
public record RaftConfig(int group, int nodeId, List<Integer> peers, long heartbeatMs, long electionMinMs,
                         long electionMaxMs, boolean preferredLeader, long maxAppendBytes, long trailingEntries,
                         long snapshotChunkBytes) {

    public static RaftConfig defaults(int group, int nodeId, List<Integer> peers, boolean preferredLeader) {
        return new RaftConfig(group, nodeId, peers, 100, 600, 1200, preferredLeader, 1 << 20, 2000, 512 << 10);
    }

    int majority() {
        return (peers.size() + 1) / 2 + 1;
    }
}
