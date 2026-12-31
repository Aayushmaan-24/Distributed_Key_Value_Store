package dev.kvstore.storage;

/**
 * The Raft log position that a set of SSTables covers. On restart the log is replayed from here.
 *
 * @param extra opaque state-machine data that must stay in step with the tables
 */
public record Checkpoint(long index, long term, byte[] extra) {
    public static final Checkpoint EMPTY = new Checkpoint(0, 0, new byte[0]);
}
