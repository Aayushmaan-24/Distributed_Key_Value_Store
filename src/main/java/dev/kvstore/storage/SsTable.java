package dev.kvstore.storage;

import dev.kvstore.util.Files2;
import dev.kvstore.util.Hashing;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Immutable sorted file.
 *
 * <pre>
 * data block*   entries [keyLen int][valueLen int, -1 = tombstone][key][value], then a CRC32C
 * index         [count] then per block [offset long][length int][firstKeyLen int][firstKey], then lastKey
 * bloom filter
 * footer        [indexOffset long][indexLength int][bloomLength int][CRC of index+bloom int][magic int]
 * </pre>
 */
final class SsTable {
    static final int BLOCK_BYTES = 4096;
    private static final int FOOTER_BYTES = 24;
    private static final int MAGIC = 0x4b565354;

    final long id;
    final Path path;
    final long sizeBytes;
    final byte[] smallest;
    final byte[] largest;
    private final FileChannel channel;
    private final byte[][] firstKeys;
    private final long[] offsets;
    private final int[] lengths;
    private final BloomFilter bloom;
    private final AtomicInteger refs = new AtomicInteger(1);
    private volatile boolean obsolete;

    private SsTable(long id, Path path) throws IOException {
        this.id = id;
        this.path = path;
        channel = FileChannel.open(path, StandardOpenOption.READ);
        try {
            sizeBytes = channel.size();
            if (sizeBytes < FOOTER_BYTES) {
                throw new IOException("truncated table " + path);
            }
            ByteBuffer footer = ByteBuffer.wrap(Files2.readFully(channel, sizeBytes - FOOTER_BYTES, FOOTER_BYTES));
            long indexOffset = footer.getLong();
            int indexLength = footer.getInt();
            int bloomLength = footer.getInt();
            int crc = footer.getInt();
            if (footer.getInt() != MAGIC || indexOffset + indexLength + bloomLength + FOOTER_BYTES != sizeBytes) {
                throw new IOException("bad footer in " + path);
            }
            byte[] meta = Files2.readFully(channel, indexOffset, indexLength + bloomLength);
            if (Files2.crc(meta, 0, meta.length) != crc) {
                throw new IOException("corrupt index in " + path);
            }
            ByteBuffer in = ByteBuffer.wrap(meta);
            int n = in.getInt();
            firstKeys = new byte[n][];
            offsets = new long[n];
            lengths = new int[n];
            for (int i = 0; i < n; i++) {
                offsets[i] = in.getLong();
                lengths[i] = in.getInt();
                firstKeys[i] = new byte[in.getInt()];
                in.get(firstKeys[i]);
            }
            smallest = firstKeys[0];
            largest = new byte[in.getInt()];
            in.get(largest);
            bloom = new BloomFilter(in, bloomLength);
        } catch (IOException | RuntimeException e) {
            channel.close();
            throw e;
        }
    }

    static SsTable open(long id, Path path) throws IOException {
        return new SsTable(id, path);
    }

    /** The value, {@link LsmStore#TOMBSTONE}, or null when this table says nothing about the key. */
    byte[] get(byte[] key) throws IOException {
        if (Arrays.compareUnsigned(key, smallest) < 0 || Arrays.compareUnsigned(key, largest) > 0
                || !bloom.mightContain(key)) {
            return null;
        }
        int i = Arrays.binarySearch(firstKeys, key, Arrays::compareUnsigned);
        ByteBuffer block = readBlock(i >= 0 ? i : -i - 2);
        while (block.hasRemaining()) {
            int keyLen = block.getInt();
            int valueLen = block.getInt();
            int keyPos = block.position();
            int cmp = Arrays.compareUnsigned(block.array(), keyPos, keyPos + keyLen, key, 0, key.length);
            if (cmp == 0) {
                block.position(keyPos + keyLen);
                return readValue(block, valueLen);
            }
            if (cmp > 0) {
                return null;
            }
            block.position(keyPos + keyLen + Math.max(0, valueLen));
        }
        return null;
    }

    private static byte[] readValue(ByteBuffer in, int len) {
        if (len < 0) {
            return LsmStore.TOMBSTONE;
        }
        byte[] v = new byte[len];
        in.get(v);
        return v;
    }

    private ByteBuffer readBlock(int i) throws IOException {
        byte[] raw = Files2.readFully(channel, offsets[i], lengths[i]);
        int len = raw.length - 4;
        if (ByteBuffer.wrap(raw, len, 4).getInt() != Files2.crc(raw, 0, len)) {
            throw new IOException("corrupt block " + i + " in " + path);
        }
        return ByteBuffer.wrap(raw, 0, len);
    }

    boolean overlaps(byte[] lo, byte[] hi) {
        return Arrays.compareUnsigned(largest, lo) >= 0 && Arrays.compareUnsigned(smallest, hi) <= 0;
    }

    Iterator<Map.Entry<byte[], byte[]>> iterator() {
        return new Iterator<>() {
            private int next;
            private ByteBuffer block = ByteBuffer.allocate(0);

            @Override
            public boolean hasNext() {
                return block.hasRemaining() || next < offsets.length;
            }

            @Override
            public Map.Entry<byte[], byte[]> next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                if (!block.hasRemaining()) {
                    try {
                        block = readBlock(next++);
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                }
                byte[] key = new byte[block.getInt()];
                int valueLen = block.getInt();
                block.get(key);
                return Map.entry(key, readValue(block, valueLen));
            }
        };
    }

    void retain() {
        refs.incrementAndGet();
    }

    void release() {
        if (refs.decrementAndGet() == 0) {
            try {
                channel.close();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            if (obsolete) {
                Files2.deleteQuietly(path);
            }
        }
    }

    /** Deletes the file once the last reader is done with it. */
    void markObsolete() {
        obsolete = true;
    }

    /** Writes one table from keys supplied in ascending order. */
    static final class Writer implements Closeable {
        private final long id;
        private final Path path;
        private final FileChannel channel;
        private final ByteArrayOutputStream block = new ByteArrayOutputStream(BLOCK_BYTES + 512);
        private final List<byte[]> firstKeys = new ArrayList<>();
        private final List<long[]> blocks = new ArrayList<>();
        private long[] hashes = new long[1024];
        private int count;
        private long written;
        private byte[] lastKey;

        Writer(long id, Path path) throws IOException {
            this.id = id;
            this.path = path;
            channel = FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                    StandardOpenOption.TRUNCATE_EXISTING);
        }

        void add(byte[] key, byte[] value) throws IOException {
            if (lastKey != null && Arrays.compareUnsigned(lastKey, key) >= 0) {
                throw new IllegalArgumentException("keys must be added in ascending order");
            }
            if (block.size() == 0) {
                firstKeys.add(key);
            }
            boolean tombstone = value == LsmStore.TOMBSTONE;
            ByteBuffer head = ByteBuffer.allocate(8).putInt(key.length).putInt(tombstone ? -1 : value.length);
            block.write(head.array(), 0, 8);
            block.write(key, 0, key.length);
            block.write(value, 0, value.length);
            if (count == hashes.length) {
                hashes = Arrays.copyOf(hashes, count * 2);
            }
            hashes[count++] = Hashing.hash64(key);
            lastKey = key;
            if (block.size() >= BLOCK_BYTES) {
                finishBlock();
            }
        }

        long bytes() {
            return written + block.size();
        }

        private void finishBlock() throws IOException {
            byte[] body = block.toByteArray();
            block.reset();
            ByteBuffer out = ByteBuffer.allocate(body.length + 4);
            out.put(body).putInt(Files2.crc(body, 0, body.length)).flip();
            blocks.add(new long[] {written, body.length + 4});
            written += body.length + 4;
            Files2.writeFully(channel, out);
        }

        /** Makes the table durable and opens it. At least one key must have been added. */
        SsTable finish() throws IOException {
            if (block.size() > 0) {
                finishBlock();
            }
            BloomFilter bloom = new BloomFilter(count);
            for (int i = 0; i < count; i++) {
                bloom.add(hashes[i]);
            }
            int indexLength = 8 + lastKey.length;
            for (byte[] k : firstKeys) {
                indexLength += 16 + k.length;
            }
            ByteBuffer out = ByteBuffer.allocate(indexLength + bloom.sizeBytes() + FOOTER_BYTES);
            out.putInt(blocks.size());
            for (int i = 0; i < blocks.size(); i++) {
                byte[] k = firstKeys.get(i);
                out.putLong(blocks.get(i)[0]).putInt((int) blocks.get(i)[1]).putInt(k.length).put(k);
            }
            out.putInt(lastKey.length).put(lastKey);
            bloom.writeTo(out);
            int crc = Files2.crc(out.array(), 0, out.position());
            out.putLong(written).putInt(indexLength).putInt(bloom.sizeBytes()).putInt(crc).putInt(MAGIC).flip();
            Files2.writeFully(channel, out);
            channel.force(true);
            channel.close();
            return open(id, path);
        }

        @Override
        public void close() throws IOException {
            channel.close();
            Files2.deleteQuietly(path);
        }
    }
}
