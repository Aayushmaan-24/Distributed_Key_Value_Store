package dev.kvstore.raft;

import dev.kvstore.proto.KeyValue;
import dev.kvstore.proto.LogEntry;
import java.io.Closeable;
import java.io.IOException;
import java.util.List;

/** What a Raft group replicates. All calls come from the group's own thread. */
public interface StateMachine extends Closeable {
    void apply(LogEntry entry) throws IOException;

    /** Position recovered from disk; replay starts after it. */
    long durableIndex();

    long durableTerm();

    SnapshotReader snapshot() throws IOException;

    SnapshotWriter snapshotWriter() throws IOException;

    /** Reads out a frozen copy of the state. */
    interface SnapshotReader extends Closeable {
        long index();

        long term();

        /** Extra state sent with the last chunk. */
        byte[] sessions();

        /** The next pairs, about maxBytes of them; empty at the end. */
        List<KeyValue> next(long maxBytes) throws IOException;
    }

    /** Replaces the state with one received from a leader. Closing without a commit discards it. */
    interface SnapshotWriter extends Closeable {
        void add(List<KeyValue> pairs) throws IOException;

        void commit(long index, long term, byte[] sessions) throws IOException;
    }
}
