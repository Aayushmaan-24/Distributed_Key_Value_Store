package dev.kvstore.storage;

import dev.kvstore.util.Files2;
import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/**
 * Log-structured merge tree with leveled compaction.
 *
 * <p>Writes go to an in-memory table; full tables are flushed to level 0 in the background and
 * merged downwards. The store keeps no log of its own: the Raft log already is a write-ahead log
 * of every change, and each flush records the {@link Checkpoint} it covers, so a restart
 * replays the log from there.
 *
 * <p>One thread writes; any number may read. Readers never block on flushes or compactions.
 */
public final class LsmStore implements Closeable {
    /** Marks a deleted key. Compared by identity, so an empty value stays distinct from a delete. */
    static final byte[] TOMBSTONE = new byte[0];

    private static final int LEVELS = 7;
    private static final int MAX_IMMUTABLE = 4;
    private static final String MANIFEST = "MANIFEST";

    /** Sizes that shape the tree. */
    public record Options(long memtableBytes, int level0Tables, long level1Bytes, long tableBytes) {
        public static final Options DEFAULT = new Options(8 << 20, 4, 64 << 20, 8 << 20);
    }

    private static final class Memtable {
        final ConcurrentSkipListMap<byte[], byte[]> map = new ConcurrentSkipListMap<>(Arrays::compareUnsigned);
        long bytes;
        Checkpoint checkpoint; // set when frozen
    }

    /** An immutable view of where data lives. Holding a reference keeps its files on disk. */
    private static final class View {
        final Memtable active;
        final List<Memtable> frozen; // newest first
        final List<List<SsTable>> levels; // level 0 newest first, the others by key
        private final AtomicInteger refs = new AtomicInteger(1);

        View(Memtable active, List<Memtable> frozen, List<List<SsTable>> levels) {
            this.active = active;
            this.frozen = frozen;
            this.levels = levels;
            levels.forEach(l -> l.forEach(SsTable::retain));
        }

        boolean tryRetain() {
            int r;
            do {
                r = refs.get();
                if (r == 0) {
                    return false;
                }
            } while (!refs.compareAndSet(r, r + 1));
            return true;
        }

        void release() {
            if (refs.decrementAndGet() == 0) {
                levels.forEach(l -> l.forEach(SsTable::release));
            }
        }
    }

    private final Path dir;
    private final Options options;
    private final Object lock = new Object();
    private final ExecutorService background;
    private final byte[][] compactPointer = new byte[LEVELS][];
    private volatile View view;
    private volatile Checkpoint durable;
    private volatile Throwable failure;
    private long nextId = 1;
    private long generation; // bumped when an installed snapshot replaces every table
    private boolean closed;

    public LsmStore(Path dir, Options options) throws IOException {
        this.dir = dir;
        this.options = options;
        Files.createDirectories(dir);
        List<List<SsTable>> levels = emptyLevels();
        durable = loadManifest(levels);
        view = new View(new Memtable(), List.of(), levels);
        levels.forEach(l -> l.forEach(SsTable::release)); // the view holds them now
        background = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "lsm-" + dir.getParent().getFileName());
            t.setDaemon(true);
            return t;
        });
    }

    private static List<List<SsTable>> emptyLevels() {
        List<List<SsTable>> levels = new ArrayList<>();
        for (int i = 0; i < LEVELS; i++) {
            levels.add(new ArrayList<>());
        }
        return levels;
    }

    // ---- reads and writes ----

    /** The current value, or null. */
    public byte[] get(byte[] key) throws IOException {
        View v = acquire();
        try {
            byte[] r = find(v, key);
            return r == TOMBSTONE ? null : r;
        } finally {
            v.release();
        }
    }

    private static byte[] find(View v, byte[] key) throws IOException {
        byte[] r = v.active.map.get(key);
        for (int i = 0; r == null && i < v.frozen.size(); i++) {
            r = v.frozen.get(i).map.get(key);
        }
        if (r != null) {
            return r;
        }
        for (SsTable t : v.levels.get(0)) {
            if ((r = t.get(key)) != null) {
                return r;
            }
        }
        for (int level = 1; level < LEVELS; level++) {
            List<SsTable> tables = v.levels.get(level);
            int lo = 0;
            int hi = tables.size(); // first table whose largest key is >= key
            while (lo < hi) {
                int mid = (lo + hi) >>> 1;
                if (Arrays.compareUnsigned(tables.get(mid).largest, key) < 0) {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            if (lo < tables.size() && (r = tables.get(lo).get(key)) != null) {
                return r;
            }
        }
        return null;
    }

    public void put(byte[] key, byte[] value) {
        write(key, value.length == 0 ? new byte[0] : value);
    }

    public void delete(byte[] key) {
        write(key, TOMBSTONE);
    }

    private void write(byte[] key, byte[] value) {
        Memtable m = view.active;
        m.map.put(key, value);
        m.bytes += key.length + value.length + 64; // rough skip-list overhead
    }

    /**
     * Called by the writer between log entries; starts a flush if the memtable is full.
     *
     * @param checkpoint builds the checkpoint covering everything written so far
     */
    public void maybeFlush(Supplier<Checkpoint> checkpoint) {
        checkHealthy();
        if (view.active.bytes >= options.memtableBytes()) {
            freeze(checkpoint.get());
        }
    }

    /** Freezes and flushes the memtable now, waiting for the result. */
    public void flush(Checkpoint checkpoint) {
        freeze(checkpoint);
        synchronized (lock) {
            while (!view.frozen.isEmpty()) {
                await();
            }
        }
    }

    private void freeze(Checkpoint checkpoint) {
        synchronized (lock) {
            while (view.frozen.size() >= MAX_IMMUTABLE) {
                await(); // writes outran the disk
            }
            Memtable m = view.active;
            if (m.map.isEmpty()) {
                return;
            }
            m.checkpoint = checkpoint;
            List<Memtable> frozen = new ArrayList<>();
            frozen.add(m);
            frozen.addAll(view.frozen);
            install(new View(new Memtable(), frozen, view.levels));
        }
        background.execute(this::flushAndCompact);
    }

    private void await() {
        checkHealthy();
        try {
            lock.wait(1000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while waiting for a flush", e);
        }
    }

    private void checkHealthy() {
        if (failure != null) {
            throw new IllegalStateException("storage background work failed", failure);
        }
    }

    /** Everything up to this point survives a crash without the log. */
    public Checkpoint durableCheckpoint() {
        return durable;
    }

    private View acquire() {
        while (true) {
            View v = view;
            if (v.tryRetain()) {
                return v;
            }
        }
    }

    private void install(View next) {
        View old = view;
        view = next;
        old.release();
        lock.notifyAll();
    }

    // ---- background work ----

    private void flushAndCompact() {
        try {
            flushOldest();
            while (compactOnce()) {
                // keep going until every level is within its limit
            }
        } catch (Throwable t) {
            failure = t;
            synchronized (lock) {
                lock.notifyAll();
            }
        }
    }

    private void flushOldest() throws IOException {
        Memtable m;
        synchronized (lock) {
            if (closed || view.frozen.isEmpty()) {
                return;
            }
            m = view.frozen.get(view.frozen.size() - 1);
        }
        List<SsTable> out = writeTables(m.map.entrySet().iterator(), Long.MAX_VALUE);
        synchronized (lock) {
            if (closed || !view.frozen.contains(m)) { // a snapshot replaced it
                discard(out);
                return;
            }
            List<List<SsTable>> levels = copyLevels();
            levels.get(0).addAll(0, out);
            writeManifest(levels, m.checkpoint);
            install(new View(view.active, view.frozen.subList(0, view.frozen.size() - 1), levels));
            out.forEach(SsTable::release);
        }
    }

    private boolean compactOnce() throws IOException {
        int level = -1;
        List<SsTable> upper = null;
        List<SsTable> lower = new ArrayList<>();
        boolean bottom = true;
        long gen;
        View v;
        synchronized (lock) {
            if (closed) {
                return false;
            }
            gen = generation;
            v = view;
            long limit = options.level1Bytes();
            if (v.levels.get(0).size() >= options.level0Tables()) {
                level = 0;
                upper = v.levels.get(0);
            }
            for (int i = 1; level < 0 && i < LEVELS - 1; i++, limit *= 10) {
                if (v.levels.get(i).stream().mapToLong(t -> t.sizeBytes).sum() > limit) {
                    level = i;
                    upper = List.of(nextToCompact(i, v.levels.get(i)));
                }
            }
            if (level < 0) {
                return false;
            }
            byte[] lo = upper.stream().map(t -> t.smallest).min(Arrays::compareUnsigned).get();
            byte[] hi = upper.stream().map(t -> t.largest).max(Arrays::compareUnsigned).get();
            for (SsTable t : v.levels.get(level + 1)) {
                if (t.overlaps(lo, hi)) {
                    lower.add(t);
                    lo = Arrays.compareUnsigned(t.smallest, lo) < 0 ? t.smallest : lo;
                    hi = Arrays.compareUnsigned(t.largest, hi) > 0 ? t.largest : hi;
                }
            }
            for (int i = level + 2; i < LEVELS; i++) {
                for (SsTable t : v.levels.get(i)) {
                    bottom &= !t.overlaps(lo, hi);
                }
            }
            v.tryRetain(); // cannot fail: it is the current view and we hold the lock
        }
        try {
            List<Iterator<Map.Entry<byte[], byte[]>>> sources = new ArrayList<>();
            upper.forEach(t -> sources.add(t.iterator()));
            lower.forEach(t -> sources.add(t.iterator()));
            // A tombstone may go once no deeper level could still hold an older value.
            List<SsTable> out = writeTables(new MergingIterator(sources, bottom), options.tableBytes());
            Set<SsTable> inputs = new HashSet<>(upper);
            inputs.addAll(lower);
            synchronized (lock) {
                if (closed || gen != generation) {
                    discard(out);
                    return false;
                }
                List<List<SsTable>> levels = copyLevels();
                levels.forEach(l -> l.removeIf(inputs::contains));
                levels.get(level + 1).addAll(out);
                levels.get(level + 1).sort((a, b) -> Arrays.compareUnsigned(a.smallest, b.smallest));
                writeManifest(levels, durable);
                inputs.forEach(SsTable::markObsolete);
                install(new View(view.active, view.frozen, levels));
                out.forEach(SsTable::release);
            }
            return true;
        } finally {
            v.release();
        }
    }

    /** Walks round each level so that every key range gets its turn. */
    private SsTable nextToCompact(int level, List<SsTable> tables) {
        SsTable pick = tables.get(0);
        for (SsTable t : tables) {
            if (compactPointer[level] != null && Arrays.compareUnsigned(t.smallest, compactPointer[level]) > 0) {
                pick = t;
                break;
            }
        }
        compactPointer[level] = pick.smallest;
        return pick;
    }

    private List<SsTable> writeTables(Iterator<Map.Entry<byte[], byte[]>> in, long maxBytes) throws IOException {
        List<SsTable> out = new ArrayList<>();
        TableSink sink = new TableSink(out, maxBytes);
        while (in.hasNext()) {
            Map.Entry<byte[], byte[]> e = in.next();
            sink.add(e.getKey(), e.getValue());
        }
        sink.finish();
        return out;
    }

    private static void discard(List<SsTable> tables) {
        tables.forEach(SsTable::markObsolete);
        tables.forEach(SsTable::release);
    }

    private List<List<SsTable>> copyLevels() {
        List<List<SsTable>> copy = new ArrayList<>();
        view.levels.forEach(l -> copy.add(new ArrayList<>(l)));
        return copy;
    }

    /** Splits a sorted stream over as many tables as needed. */
    private final class TableSink {
        private final List<SsTable> out;
        private final long maxBytes;
        private SsTable.Writer writer;

        TableSink(List<SsTable> out, long maxBytes) {
            this.out = out;
            this.maxBytes = maxBytes;
        }

        void add(byte[] key, byte[] value) throws IOException {
            if (writer == null) {
                long id;
                synchronized (lock) {
                    id = nextId++;
                }
                writer = new SsTable.Writer(id, tablePath(id));
            }
            writer.add(key, value);
            if (writer.bytes() >= maxBytes) {
                finish();
            }
        }

        void finish() throws IOException {
            if (writer != null) {
                out.add(writer.finish());
                writer = null;
            }
        }

        void abort() throws IOException {
            if (writer != null) {
                writer.close();
                writer = null;
            }
            discard(out);
        }
    }

    // ---- snapshots ----

    /** A frozen, sorted copy of the live data, for a follower that fell too far behind. */
    public final class Snapshot implements Closeable {
        public final Checkpoint checkpoint;
        private final View pinned;
        private final Iterator<Map.Entry<byte[], byte[]>> entries;

        private Snapshot(Checkpoint checkpoint, View pinned) {
            this.checkpoint = checkpoint;
            this.pinned = pinned;
            List<Iterator<Map.Entry<byte[], byte[]>>> sources = new ArrayList<>();
            pinned.frozen.forEach(m -> sources.add(m.map.entrySet().iterator()));
            pinned.levels.forEach(l -> l.forEach(t -> sources.add(t.iterator())));
            entries = new MergingIterator(sources, true);
        }

        public Iterator<Map.Entry<byte[], byte[]>> entries() {
            return entries;
        }

        @Override
        public void close() {
            pinned.release();
        }
    }

    /** Must be called by the writer thread, with a checkpoint covering everything written so far. */
    public Snapshot snapshot(Checkpoint checkpoint) {
        freeze(checkpoint); // later writes go to a new memtable, outside the snapshot
        return new Snapshot(checkpoint, acquire());
    }

    /** Receives another node's snapshot, then swaps it in as one atomic step. */
    public final class Installer implements Closeable {
        private final List<SsTable> tables = new ArrayList<>();
        private final TableSink sink = new TableSink(tables, options.tableBytes());
        private boolean finished;

        public void add(byte[] key, byte[] value) throws IOException {
            sink.add(key, value.length == 0 ? new byte[0] : value);
        }

        public void commit(Checkpoint checkpoint) throws IOException {
            sink.finish();
            synchronized (lock) {
                List<List<SsTable>> levels = emptyLevels();
                levels.get(1).addAll(tables);
                writeManifest(levels, checkpoint);
                generation++;
                view.levels.forEach(l -> l.forEach(SsTable::markObsolete));
                install(new View(new Memtable(), List.of(), levels));
                tables.forEach(SsTable::release);
            }
            finished = true;
        }

        @Override
        public void close() throws IOException {
            if (!finished) {
                finished = true;
                sink.abort();
            }
        }
    }

    public Installer installer() {
        return new Installer();
    }

    // ---- manifest ----

    private Path tablePath(long id) {
        return dir.resolve(String.format("%012d.sst", id));
    }

    private void writeManifest(List<List<SsTable>> levels, Checkpoint cp) throws IOException {
        Files2.syncDir(dir); // the tables' directory entries must be durable before anything refers to them
        int tables = levels.stream().mapToInt(List::size).sum();
        ByteBuffer out = ByteBuffer.allocate(20 + cp.extra().length + 4 * LEVELS + 8 * tables);
        out.putLong(cp.index()).putLong(cp.term()).putInt(cp.extra().length).put(cp.extra());
        for (List<SsTable> level : levels) {
            out.putInt(level.size());
            level.forEach(t -> out.putLong(t.id));
        }
        Files2.writeAtomically(dir.resolve(MANIFEST), out.array());
        durable = cp;
    }

    private Checkpoint loadManifest(List<List<SsTable>> levels) throws IOException {
        ByteBuffer in = Files2.readChecked(dir.resolve(MANIFEST));
        Checkpoint cp = Checkpoint.EMPTY;
        Set<Path> live = new HashSet<>();
        if (in != null) {
            long index = in.getLong();
            long term = in.getLong();
            byte[] extra = new byte[in.getInt()];
            in.get(extra);
            cp = new Checkpoint(index, term, extra);
            for (List<SsTable> level : levels) {
                for (int n = in.getInt(); n > 0; n--) {
                    long id = in.getLong();
                    level.add(SsTable.open(id, tablePath(id)));
                    live.add(tablePath(id));
                    nextId = Math.max(nextId, id + 1);
                }
            }
        }
        for (Path p : Files2.list(dir, ".sst")) {
            if (!live.contains(p)) {
                Files2.deleteQuietly(p); // left by a flush or compaction that never committed
            }
        }
        return cp;
    }

    /** Number of tables in each level. */
    public int[] levelSizes() {
        return view.levels.stream().mapToInt(List::size).toArray();
    }

    /** Stops without flushing: whatever is only in memory is in the Raft log. */
    @Override
    public void close() {
        synchronized (lock) {
            if (closed) {
                return;
            }
            closed = true;
            lock.notifyAll();
        }
        background.shutdown();
        try {
            if (!background.awaitTermination(60, TimeUnit.SECONDS)) {
                throw new IllegalStateException("background work did not stop");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        view.release();
    }

}
