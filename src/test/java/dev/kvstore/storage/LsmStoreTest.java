package dev.kvstore.storage;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.kvstore.util.Files2;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class LsmStoreTest {
    /** Small enough that a few thousand writes exercise several levels. */
    private static final LsmStore.Options TINY = new LsmStore.Options(8 << 10, 3, 32 << 10, 8 << 10);

    @TempDir
    Path tmp;

    private LsmStore open() throws IOException {
        return new LsmStore(tmp.resolve("shard").resolve("lsm"), TINY);
    }

    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static Checkpoint at(long index) {
        return new Checkpoint(index, 1, b("extra-" + index));
    }

    @Test
    void readsBackWritesOverwritesAndDeletes() throws IOException {
        try (LsmStore s = open()) {
            s.put(b("a"), b("1"));
            s.put(b("a"), b("2"));
            s.put(b("empty"), b(""));
            s.put(b("gone"), b("x"));
            s.flush(at(1));
            s.delete(b("gone"));
            for (int round = 0; round < 2; round++) { // from the memtable, then from tables
                assertArrayEquals(b("2"), s.get(b("a")));
                assertArrayEquals(b(""), s.get(b("empty")), "an empty value is not a missing one");
                assertNull(s.get(b("gone")));
                assertNull(s.get(b("never")));
                s.flush(at(2));
            }
        }
    }

    @Test
    void behavesLikeASortedMapAcrossFlushesCompactionsAndRestarts() throws IOException {
        TreeMap<String, String> model = new TreeMap<>();
        TreeMap<String, String> durable = new TreeMap<>();
        Random random = new Random(42);
        LsmStore s = open();
        for (int i = 1; i <= 40_000; i++) {
            String key = "key-" + random.nextInt(3000);
            if (random.nextInt(4) == 0) {
                s.delete(b(key));
                model.remove(key);
            } else {
                String value = "value-" + i + "-".repeat(random.nextInt(40));
                s.put(b(key), b(value));
                model.put(key, value);
            }
            long index = i;
            s.maybeFlush(() -> at(index));
            if (i % 8000 == 0) {
                s.flush(at(i));
                durable = new TreeMap<>(model);
                s.put(b("unflushed"), b("lost on restart: the Raft log would replay it"));
                s.close();
                s = open();
                assertEquals(i, s.durableCheckpoint().index());
                assertArrayEquals(b("extra-" + i), s.durableCheckpoint().extra());
                check(durable, s);
            }
        }
        int[] levels = s.levelSizes();
        assertTrue(levels[1] > 0 && levels[2] > 0, "expected several levels: " + Arrays.toString(levels));
        s.close();
    }

    private static void check(TreeMap<String, String> model, LsmStore s) throws IOException {
        for (int k = 0; k < 3000; k++) {
            byte[] v = s.get(b("key-" + k));
            assertEquals(model.get("key-" + k), v == null ? null : new String(v, StandardCharsets.UTF_8));
        }
        try (LsmStore.Snapshot snapshot = s.snapshot(s.durableCheckpoint())) {
            Iterator<Map.Entry<byte[], byte[]>> it = snapshot.entries();
            for (Map.Entry<String, String> e : model.entrySet()) {
                Map.Entry<byte[], byte[]> got = it.next();
                assertEquals(e.getKey(), new String(got.getKey(), StandardCharsets.UTF_8));
                assertEquals(e.getValue(), new String(got.getValue(), StandardCharsets.UTF_8));
            }
            assertFalse(it.hasNext());
        }
    }

    @Test
    void compactionDropsOverwrittenDataAndDeletesOldFiles() throws Exception {
        try (LsmStore s = open()) {
            for (int round = 1; round <= 30; round++) {
                for (int k = 0; k < 50; k++) {
                    s.put(b("k" + k), new byte[100]);
                }
                s.flush(at(round));
            }
            for (int k = 0; k < 50; k++) {
                s.delete(b("k" + k));
            }
            s.flush(at(31));
            long deadline = System.nanoTime() + 10_000_000_000L;
            while (s.levelSizes()[0] >= TINY.level0Tables() && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertTrue(Files2.list(tmp.resolve("shard/lsm"), ".sst").size() <= 5);
        }
    }

    @Test
    void snapshotIsFrozenAndInstallReplacesEverything() throws IOException {
        try (LsmStore source = open();
             LsmStore target = new LsmStore(tmp.resolve("other").resolve("lsm"), TINY)) {
            for (int i = 0; i < 2000; i++) {
                source.put(b("k" + i), b("old"));
            }
            target.put(b("stale"), b("must vanish"));
            target.flush(at(1));
            target.put(b("stale2"), b("must vanish"));
            try (LsmStore.Snapshot snap = source.snapshot(at(7));
                 LsmStore.Installer in = target.installer()) {
                for (int i = 0; i < 2000; i++) {
                    source.put(b("k" + i), b("new"));
                }
                source.flush(at(8));
                while (snap.entries().hasNext()) {
                    Map.Entry<byte[], byte[]> e = snap.entries().next();
                    in.add(e.getKey(), e.getValue());
                }
                in.commit(snap.checkpoint);
            }
            assertArrayEquals(b("new"), source.get(b("k5")));
            assertArrayEquals(b("old"), target.get(b("k5")));
            assertNull(target.get(b("stale")));
            assertNull(target.get(b("stale2")));
            assertEquals(7, target.durableCheckpoint().index());
        }
    }

    @Test
    void abandonedInstallLeavesTheStoreAlone() throws IOException {
        try (LsmStore s = open()) {
            s.put(b("a"), b("1"));
            s.flush(at(1));
            try (LsmStore.Installer in = s.installer()) {
                for (int i = 10_000; i < 11_000; i++) {
                    in.add(b("k" + i), b("some value"));
                }
            }
            assertArrayEquals(b("1"), s.get(b("a")));
            assertEquals(1, Files2.list(tmp.resolve("shard/lsm"), ".sst").size());
        }
    }

    @Test
    void readersNeverSeeAGapWhileTablesAreReplaced() throws Exception {
        try (LsmStore s = open()) {
            for (int k = 0; k < 200; k++) {
                s.put(b("k" + k), b("0"));
            }
            AtomicBoolean stop = new AtomicBoolean();
            AtomicReference<Throwable> problem = new AtomicReference<>();
            Thread reader = new Thread(() -> {
                try {
                    Random r = new Random();
                    while (!stop.get()) {
                        assertNotNull(s.get(b("k" + r.nextInt(200))));
                    }
                } catch (Throwable t) {
                    problem.set(t);
                }
            });
            reader.start();
            for (int i = 1; i < 60_000; i++) {
                s.put(b("k" + i % 200), b("value " + i));
                long index = i;
                s.maybeFlush(() -> at(index));
            }
            stop.set(true);
            reader.join();
            assertNull(problem.get(), () -> "reader failed: " + problem.get());
        }
    }

    @Test
    void removesFilesLeftByACrash() throws IOException {
        open().close();
        Path orphan = tmp.resolve("shard/lsm/000000000099.sst");
        Files.write(orphan, b("half-written"));
        open().close();
        assertFalse(Files.exists(orphan));
    }

    @Test
    void detectsCorruption() throws IOException {
        try (LsmStore s = open()) {
            s.put(b("a"), b("1"));
            s.flush(at(1));
        }
        Path table = Files2.list(tmp.resolve("shard/lsm"), ".sst").get(0);
        byte[] good = Files.readAllBytes(table);

        flip(table, good, 10); // inside the data block
        try (LsmStore s = open()) {
            assertThrows(IOException.class, () -> s.get(b("a")));
            assertThrows(UncheckedIOException.class, () -> s.snapshot(at(1)).entries());
        }
        flip(table, good, good.length - 40); // index or bloom filter
        assertThrows(IOException.class, this::open);
        flip(table, good, good.length - 1); // magic
        assertThrows(IOException.class, this::open);
        Files.write(table, new byte[3]);
        assertThrows(IOException.class, this::open);

        Files.write(table, good);
        Path manifest = tmp.resolve("shard/lsm/MANIFEST");
        flip(manifest, Files.readAllBytes(manifest), 3);
        assertThrows(IOException.class, this::open);
    }

    private static void flip(Path file, byte[] good, int position) throws IOException {
        byte[] bad = good.clone();
        bad[position] ^= 1;
        Files.write(file, bad);
    }

    @Test
    void tableWriterRejectsUnsortedKeys() throws IOException {
        try (SsTable.Writer w = new SsTable.Writer(1, tmp.resolve("t.sst"))) {
            w.add(b("b"), b(""));
            assertThrows(IllegalArgumentException.class, () -> w.add(b("a"), b("")));
        }
        assertEquals(List.of(), Files2.list(tmp, ".sst"));
    }

    @Test
    void bloomFilterHasNoFalseNegativesAndFewFalsePositives() {
        BloomFilter f = new BloomFilter(10_000);
        for (int i = 0; i < 10_000; i++) {
            f.add(dev.kvstore.util.Hashing.hash64(b("in" + i)));
        }
        int wrong = 0;
        for (int i = 0; i < 10_000; i++) {
            assertTrue(f.mightContain(b("in" + i)));
            wrong += f.mightContain(b("out" + i)) ? 1 : 0;
        }
        assertTrue(wrong < 300, "false positives: " + wrong);
    }

    @Test
    void failsLoudlyWhenAFlushCannotBeWritten() throws IOException {
        LsmStore s = open();
        s.put(b("a"), b("1"));
        Files.createDirectory(tmp.resolve("shard/lsm/000000000001.sst")); // in the way of the first table
        assertThrows(IllegalStateException.class, () -> s.flush(at(1)));
        assertThrows(IllegalStateException.class, () -> s.maybeFlush(() -> at(1)));
    }
}
