package dev.kvstore.raft;

/** This node cannot serve the request; a write that was already under way may still take effect. */
public final class NotLeaderException extends RuntimeException {
    private final int leader;

    public NotLeaderException(int leader) {
        super("not the leader" + (leader == 0 ? "" : ", try node " + leader), null, false, false);
        this.leader = leader;
    }

    /** Best guess at the leader, 0 if unknown. */
    public int leader() {
        return leader;
    }
}
