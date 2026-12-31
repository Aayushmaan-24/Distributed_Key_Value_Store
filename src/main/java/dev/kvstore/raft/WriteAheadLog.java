package dev.kvstore.raft;

import com.google.protobuf.ByteString;
import dev.kvstore.proto.LogEntry;
import dev.kvstore.util.Files2;
import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.zip.CRC32C;

/**
 * The Raft log on disk, which doubles as the store's write-ahead log.
 *
 * <p>Appends are buffered until {@link #sync()}, so one fsync covers every entry that arrived
 * since the last one (group commit). Nothing may be acknowledged before that call returns.
 *
 * <p>Segment layout: {@code [magic int][prevIndex long][prevTerm long][crc int]}, then records of
 * {@code [crc int][dataLength int][index long][term long][data]}. A crash in the middle of a write
 * leaves an invalid record at the end of the last segment; opening the log cuts it off. Such a
 * record was never synced, hence never acknowledged.
 *
 * <p>Not thread safe: only the owning Raft thread may use it.
 */
public final class WriteAheadLog implements Closeable {
    private static final int MAGIC = 0x4b56574c;
    private static final int SEGMENT_HEADER = 24;
    private static final int RECORD_HEADER = 24;

    private static final class Segment {
        final Path path;
        final FileChannel channel;
        final long prevIndex;
        final long prevTerm;
        long size; // includes buffered bytes

        Segment(Path path, FileChannel channel, long prevIndex, long prevTerm, long size) {
            this.path = path;
            this.channel = channel;
            this.prevIndex = prevIndex;
            this.prevTerm = prevTerm;
            this.size = size;
        }
    }

    private final Path dir;
    private final long segmentBytes;
    private final boolean fsync;
    private final List<Segment> segments = new ArrayList<>();
    private final List<LogEntry> entries = new ArrayList<>(); // entries.get(0) has index firstIndex()
    private final List<Long> offsets = new ArrayList<>(); // where each entry starts in its segment
    private ByteBuffer buffer = ByteBuffer.allocateDirect(1 << 20);
    private boolean dirty;
    private long syncedBytes;

    public WriteAheadLog(Path dir, long segmentBytes, boolean fsync) throws IOException {
        this.dir = dir;
        this.segmentBytes = segmentBytes;
        this.fsync = fsync;
        Files.createDirectories(dir);
        recover();
    }

    private void recover() throws IOException {
        List<Path> files = Files2.list(dir, ".wal");
        for (int i = 0; i < files.size(); i++) {
            boolean last = i == files.size() - 1;
            FileChannel ch = FileChannel.open(files.get(i), StandardOpenOption.READ, StandardOpenOption.WRITE);
            long fileSize = ch.size();
            ByteBuffer in = ByteBuffer.wrap(Files2.readFully(ch, 0, (int) fileSize));
            if (fileSize < SEGMENT_HEADER || in.getInt(0) != MAGIC
                    || in.getInt(20) != Files2.crc(in.array(), 0, 20)) {
                ch.close();
                if (!last) {
                    throw new IOException("corrupt segment header in " + files.get(i));
                }
                Files2.deleteQuietly(files.get(i)); // crashed while creating it
                break;
            }
            Segment s = new Segment(files.get(i), ch, in.getLong(4), in.getLong(12), SEGMENT_HEADER);
            if (!segments.isEmpty() && s.prevIndex != lastIndex()) {
                throw new IOException("gap in the log before " + s.path);
            }
            segments.add(s);
            in.position(SEGMENT_HEADER);
            while (readRecord(in)) {
                offsets.add(s.size);
                s.size = in.position();
            }
            if (s.size < fileSize) {
                if (!last) {
                    throw new IOException("corrupt record in the middle of the log: " + s.path);
                }
                ch.truncate(s.size);
                ch.force(true);
            }
            ch.position(s.size);
        }
        if (segments.isEmpty()) {
            addSegment(0, 0);
        }
        syncedBytes = tail().size;
    }

    private boolean readRecord(ByteBuffer in) {
        if (in.remaining() < RECORD_HEADER) {
            return false;
        }
        int start = in.position();
        int crc = in.getInt(start);
        int len = in.getInt(start + 4);
        if (len < 0 || len > in.remaining() - RECORD_HEADER
                || Files2.crc(in.array(), start + 4, RECORD_HEADER - 4 + len) != crc
                || in.getLong(start + 8) != lastIndex() + 1) {
            return false;
        }
        entries.add(LogEntry.newBuilder()
                .setIndex(in.getLong(start + 8))
                .setTerm(in.getLong(start + 16))
                .setData(ByteString.copyFrom(in.array(), start + RECORD_HEADER, len))
                .build());
        in.position(start + RECORD_HEADER + len);
        return true;
    }

    private Segment tail() {
        return segments.get(segments.size() - 1);
    }

    private void addSegment(long prevIndex, long prevTerm) throws IOException {
        Path path = dir.resolve(String.format("%020d.wal", prevIndex + 1));
        FileChannel ch = FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.READ,
                StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING);
        ByteBuffer h = ByteBuffer.allocate(SEGMENT_HEADER).putInt(MAGIC).putLong(prevIndex).putLong(prevTerm);
        h.putInt(Files2.crc(h.array(), 0, 20)).flip();
        Files2.writeFully(ch, h);
        ch.force(true);
        Files2.syncDir(dir);
        segments.add(new Segment(path, ch, prevIndex, prevTerm, SEGMENT_HEADER));
        syncedBytes = SEGMENT_HEADER;
    }

    // ---- queries ----

    /** Index of the oldest entry still held; one past {@link #lastIndex()} when the log is empty. */
    public long firstIndex() {
        return segments.isEmpty() ? 1 : segments.get(0).prevIndex + 1;
    }

    public long lastIndex() {
        return firstIndex() + entries.size() - 1;
    }

    public long lastTerm() {
        return termAt(lastIndex());
    }

    /** Term of an entry, or of the position just before the first one; -1 if unknown. */
    public long termAt(long index) {
        if (index == firstIndex() - 1) {
            return segments.get(0).prevTerm;
        }
        return index < firstIndex() || index > lastIndex() ? -1 : entry(index).getTerm();
    }

    public LogEntry entry(long index) {
        return entries.get((int) (index - firstIndex()));
    }

    /** Consecutive entries starting at {@code from}: at least one if there is any, then up to maxBytes. */
    public List<LogEntry> entriesFrom(long from, long maxBytes) {
        if (from > lastIndex()) {
            return Collections.emptyList();
        }
        List<LogEntry> out = new ArrayList<>();
        long bytes = 0;
        for (long i = from; i <= lastIndex(); i++) {
            LogEntry e = entry(i);
            bytes += e.getData().size() + 16;
            if (!out.isEmpty() && bytes > maxBytes) {
                break;
            }
            out.add(e);
        }
        return out;
    }

    // ---- changes ----

    public void append(LogEntry e) throws IOException {
        if (e.getIndex() != lastIndex() + 1) {
            throw new IllegalArgumentException("expected index " + (lastIndex() + 1) + ", got " + e.getIndex());
        }
        if (tail().size >= segmentBytes) {
            dirty = true;
            sync(); // only the last segment may ever hold unsynced records
            addSegment(lastIndex(), lastTerm());
        }
        int len = e.getData().size();
        ByteBuffer head = ByteBuffer.allocate(RECORD_HEADER);
        head.putInt(0).putInt(len).putLong(e.getIndex()).putLong(e.getTerm());
        CRC32C crc = new CRC32C();
        crc.update(head.array(), 4, RECORD_HEADER - 4);
        crc.update(e.getData().asReadOnlyByteBuffer());
        head.putInt(0, (int) crc.getValue()).flip();
        if (buffer.remaining() < RECORD_HEADER + len) {
            writeBuffer();
            if (buffer.capacity() < RECORD_HEADER + len) {
                buffer = ByteBuffer.allocateDirect(RECORD_HEADER + len);
            }
        }
        buffer.put(head).put(e.getData().asReadOnlyByteBuffer());
        entries.add(e);
        offsets.add(tail().size);
        tail().size += RECORD_HEADER + len;
        dirty = true;
    }

    private void writeBuffer() throws IOException {
        buffer.flip();
        Files2.writeFully(tail().channel, buffer);
        buffer.clear();
    }

    /** Makes every change so far durable. */
    public void sync() throws IOException {
        if (!dirty) {
            return;
        }
        writeBuffer();
        if (fsync) {
            tail().channel.force(false);
        }
        syncedBytes = tail().size;
        dirty = false;
    }

    /** Drops {@code index} and everything after it: a follower discarding entries its leader does not have. */
    public void truncateFrom(long index) throws IOException {
        if (index < firstIndex() || index > lastIndex()) {
            throw new IllegalArgumentException("cannot truncate from " + index);
        }
        writeBuffer();
        while (tail().prevIndex >= index) {
            removeSegment(segments.size() - 1);
        }
        int keep = (int) (index - firstIndex());
        long offset = offsets.get(keep);
        tail().channel.truncate(offset);
        tail().channel.position(offset);
        tail().size = offset;
        entries.subList(keep, entries.size()).clear();
        offsets.subList(keep, offsets.size()).clear();
        syncedBytes = Math.min(syncedBytes, offset);
        dirty = true;
    }

    private void removeSegment(int i) throws IOException {
        Segment s = segments.remove(i);
        s.channel.close();
        Files2.deleteQuietly(s.path);
        Files2.syncDir(dir);
    }

    /** Deletes whole segments whose entries are all at or below {@code index}. */
    public void compactTo(long index) throws IOException {
        while (segments.size() > 1 && segments.get(1).prevIndex <= index) {
            int drop = (int) (segments.get(1).prevIndex - segments.get(0).prevIndex);
            removeSegment(0);
            entries.subList(0, drop).clear();
            offsets.subList(0, drop).clear();
        }
    }

    /** Restarts the log just after a snapshot that replaced everything in it. */
    public void reset(long index, long term) throws IOException {
        buffer.clear();
        while (!segments.isEmpty()) {
            removeSegment(segments.size() - 1);
        }
        entries.clear();
        offsets.clear();
        dirty = false;
        addSegment(index, term);
    }

    /** Simulates a power cut for tests: whatever was not synced is lost, then garbage is left behind. */
    void powerCut(byte[] tornWrite) throws IOException {
        tail().channel.truncate(syncedBytes);
        tail().channel.position(syncedBytes);
        Files2.writeFully(tail().channel, ByteBuffer.wrap(tornWrite));
        for (Segment s : segments) {
            s.channel.close();
        }
    }

    @Override
    public void close() throws IOException {
        sync();
        for (Segment s : segments) {
            s.channel.close();
        }
    }
}
