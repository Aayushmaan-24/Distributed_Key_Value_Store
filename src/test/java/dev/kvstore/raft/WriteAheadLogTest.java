package dev.kvstore.raft;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import dev.kvstore.proto.LogEntry;
import dev.kvstore.util.Files2;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class WriteAheadLogTest {
    @TempDir
    Path dir;

    private WriteAheadLog open() throws IOException {
        return new WriteAheadLog(dir, 1000, true);
    }

    private static LogEntry entry(long index, long term) {
        return LogEntry.newBuilder().setIndex(index).setTerm(term)
                .setData(ByteString.copyFromUtf8("payload-" + index + "-" + term)).build();
    }

    private static void fill(WriteAheadLog log, long from, long to, long term) throws IOException {
        for (long i = from; i <= to; i++) {
            log.append(entry(i, term));
        }
    }

    private static void check(WriteAheadLog log, long first, long last) {
        assertEquals(first, log.firstIndex());
        assertEquals(last, log.lastIndex());
        for (long i = first; i <= last; i++) {
            assertEquals(entry(i, log.termAt(i)), log.entry(i));
        }
    }

    @Test
    void replaysEverythingAfterARestart() throws IOException {
        try (WriteAheadLog log = open()) {
            assertEquals(0, log.lastTerm());
            fill(log, 1, 100, 3);
        }
        assertTrue(Files2.list(dir, ".wal").size() > 3, "should have used several segments");
        try (WriteAheadLog log = open()) {
            check(log, 1, 100);
            assertThrows(IllegalArgumentException.class, () -> log.append(entry(102, 3)));
            fill(log, 101, 110, 4);
        }
        try (WriteAheadLog log = open()) {
            check(log, 1, 110);
            assertEquals(4, log.lastTerm());
        }
    }

    @Test
    void powerCutKeepsSyncedEntriesAndDropsTheTornOne() throws IOException {
        for (int garbage : new int[] {0, 1, 23, 24, 60}) {
            WriteAheadLog log = open();
            long base = log.lastIndex();
            fill(log, base + 1, base + 40, 1);
            log.sync();
            fill(log, base + 41, base + 50, 1); // never synced, so never acknowledged
            byte[] torn = new byte[garbage];
            Arrays.fill(torn, (byte) 0x5a);
            if (garbage == 60) {
                torn = Arrays.copyOf(new byte[] {1, 2, 3, 4, 0, 0, 0, 8}, 60); // plausible header, wrong checksum
            }
            log.powerCut(torn);
            try (WriteAheadLog again = open()) {
                assertTrue(again.lastIndex() >= base + 40);
                assertTrue(again.lastIndex() < base + 50);
                check(again, 1, again.lastIndex());
            }
        }
    }

    @Test
    void truncationSurvivesARestart() throws IOException {
        try (WriteAheadLog log = open()) {
            fill(log, 1, 100, 1);
            log.truncateFrom(98); // same segment
            log.truncateFrom(31); // several segments back, entries still buffered
            assertThrows(IllegalArgumentException.class, () -> log.truncateFrom(31));
            fill(log, 31, 35, 2);
        }
        try (WriteAheadLog log = open()) {
            check(log, 1, 35);
            assertEquals(1, log.termAt(30));
            assertEquals(2, log.termAt(31));
        }
    }

    @Test
    void compactionDropsOldSegmentsOnly() throws IOException {
        try (WriteAheadLog log = open()) {
            fill(log, 1, 100, 1);
            log.compactTo(50);
            assertTrue(log.firstIndex() > 20 && log.firstIndex() <= 51);
            assertEquals(1, log.termAt(log.firstIndex() - 1));
            assertEquals(-1, log.termAt(log.firstIndex() - 2));
            assertEquals(-1, log.termAt(101));
        }
        try (WriteAheadLog log = open()) {
            check(log, log.firstIndex(), 100);
            assertTrue(log.firstIndex() > 20);
        }
    }

    @Test
    void resetStartsAfterASnapshot() throws IOException {
        try (WriteAheadLog log = open()) {
            fill(log, 1, 50, 1);
            log.reset(500, 7);
            assertEquals(500, log.lastIndex());
            assertEquals(7, log.lastTerm());
            fill(log, 501, 510, 8);
        }
        try (WriteAheadLog log = open()) {
            check(log, 501, 510);
            assertEquals(7, log.termAt(500));
        }
    }

    @Test
    void batchesRespectTheSizeLimitButAlwaysMakeProgress() throws IOException {
        try (WriteAheadLog log = open()) {
            assertEquals(List.of(), log.entriesFrom(1, 1000));
            fill(log, 1, 10, 1);
            assertEquals(1, log.entriesFrom(1, 1).size());
            assertEquals(10, log.entriesFrom(1, 1 << 20).size());
            log.append(LogEntry.newBuilder().setIndex(11).setTerm(1)
                    .setData(ByteString.copyFrom(new byte[3 << 20])).build()); // larger than the write buffer
        }
        try (WriteAheadLog log = open()) {
            assertEquals(3 << 20, log.entry(11).getData().size());
        }
    }

    @Test
    void refusesToSkipDamageInTheMiddle() throws IOException {
        try (WriteAheadLog log = open()) {
            fill(log, 1, 100, 1);
        }
        List<Path> files = Files2.list(dir, ".wal");
        byte[] good = Files.readAllBytes(files.get(1));

        byte[] bad = good.clone();
        bad[200] ^= 1;
        Files.write(files.get(1), bad);
        assertThrows(IOException.class, this::open);

        bad = good.clone();
        bad[0] ^= 1;
        Files.write(files.get(1), bad);
        assertThrows(IOException.class, this::open);

        Files.delete(files.get(1));
        assertThrows(IOException.class, this::open);
    }

    @Test
    void survivesACrashWhileCreatingASegment() throws IOException {
        try (WriteAheadLog log = open()) {
            fill(log, 1, 5, 1);
        }
        Files.write(dir.resolve(String.format("%020d.wal", 6)), new byte[7]);
        try (WriteAheadLog log = open()) {
            check(log, 1, 5);
            fill(log, 6, 7, 1);
        }
    }

    @Test
    void hardStateIsDurableAndChecked() throws IOException {
        Path file = dir.resolve("meta").resolve("state");
        new HardState(file).update(5, 2);
        HardState again = new HardState(file);
        assertEquals(5, again.term());
        assertEquals(2, again.votedFor());
        byte[] raw = Files.readAllBytes(file);
        raw[7] ^= 1;
        Files.write(file, raw);
        assertThrows(IOException.class, () -> new HardState(file));
    }
}
