package dev.kvstore.server;

import com.google.protobuf.ByteString;
import com.google.protobuf.UnsafeByteOperations;
import dev.kvstore.proto.KeyValue;
import dev.kvstore.proto.LogEntry;
import dev.kvstore.proto.Op;
import dev.kvstore.proto.OpType;
import dev.kvstore.proto.WriteBatch;
import dev.kvstore.raft.StateMachine;
import dev.kvstore.storage.Checkpoint;
import dev.kvstore.storage.LsmStore;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

/** Applies committed batches of writes to one shard's LSM store, each write at most once. */
public final class KvStateMachine implements StateMachine {
    private final LsmStore store;
    private Sessions sessions;
    private long index;
    private long term;

    public KvStateMachine(LsmStore store) {
        this.store = store;
        Checkpoint cp = store.durableCheckpoint();
        index = cp.index();
        term = cp.term();
        sessions = Sessions.decode(cp.extra());
    }

    @Override
    public void apply(LogEntry entry) throws IOException {
        index = entry.getIndex();
        term = entry.getTerm();
        if (!entry.getData().isEmpty()) {
            WriteBatch batch = WriteBatch.parseFrom(entry.getData());
            Sessions.Session session = sessions.touch(batch.getClientId(), batch.getAckedBelow());
            for (Op op : batch.getOpsList()) {
                if (!session.firstTime(op.getSeq())) {
                    continue; // a retry of a write that did go through
                }
                if (op.getType() == OpType.PUT) {
                    store.put(op.getKey().toByteArray(), op.getValue().toByteArray());
                } else {
                    store.delete(op.getKey().toByteArray());
                }
            }
        }
        store.maybeFlush(this::checkpoint);
    }

    private Checkpoint checkpoint() {
        return new Checkpoint(index, term, sessions.encode());
    }

    @Override
    public long durableIndex() {
        return store.durableCheckpoint().index();
    }

    @Override
    public long durableTerm() {
        return store.durableCheckpoint().term();
    }

    @Override
    public SnapshotReader snapshot() {
        LsmStore.Snapshot snapshot = store.snapshot(checkpoint());
        Iterator<Map.Entry<byte[], byte[]>> it = snapshot.entries();
        return new SnapshotReader() {
            @Override
            public long index() {
                return snapshot.checkpoint.index();
            }

            @Override
            public long term() {
                return snapshot.checkpoint.term();
            }

            @Override
            public byte[] sessions() {
                return snapshot.checkpoint.extra();
            }

            @Override
            public List<KeyValue> next(long maxBytes) {
                List<KeyValue> out = new ArrayList<>();
                for (long bytes = 0; bytes < maxBytes && it.hasNext(); ) {
                    Map.Entry<byte[], byte[]> e = it.next();
                    out.add(KeyValue.newBuilder().setKey(wrap(e.getKey())).setValue(wrap(e.getValue())).build());
                    bytes += e.getKey().length + e.getValue().length;
                }
                return out;
            }

            @Override
            public void close() {
                snapshot.close();
            }
        };
    }

    private static ByteString wrap(byte[] immutable) {
        return UnsafeByteOperations.unsafeWrap(immutable);
    }

    @Override
    public SnapshotWriter snapshotWriter() {
        LsmStore.Installer installer = store.installer();
        return new SnapshotWriter() {
            @Override
            public void add(List<KeyValue> pairs) throws IOException {
                for (KeyValue kv : pairs) {
                    installer.add(kv.getKey().toByteArray(), kv.getValue().toByteArray());
                }
            }

            @Override
            public void commit(long newIndex, long newTerm, byte[] encoded) throws IOException {
                installer.commit(new Checkpoint(newIndex, newTerm, encoded));
                index = newIndex;
                term = newTerm;
                sessions = Sessions.decode(encoded);
            }

            @Override
            public void close() throws IOException {
                installer.close();
            }
        };
    }

    @Override
    public void close() {
        store.close();
    }
}
