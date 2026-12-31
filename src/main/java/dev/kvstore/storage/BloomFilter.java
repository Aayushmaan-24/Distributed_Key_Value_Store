package dev.kvstore.storage;

import dev.kvstore.util.Hashing;
import java.nio.ByteBuffer;

/** Lets a point read skip SSTables that cannot hold the key. About 1% false positives. */
final class BloomFilter {
    private static final int BITS_PER_KEY = 10;
    private static final int HASHES = 7;

    private final long[] words;

    BloomFilter(int expectedKeys) {
        words = new long[(int) Math.max(1, ((long) expectedKeys * BITS_PER_KEY + 63) / 64)];
    }

    BloomFilter(ByteBuffer in, int bytes) {
        words = new long[bytes / 8];
        for (int i = 0; i < words.length; i++) {
            words[i] = in.getLong();
        }
    }

    void add(long hash) {
        long step = Long.rotateLeft(hash, 32) | 1;
        for (int i = 0; i < HASHES; i++, hash += step) {
            int bit = slot(hash);
            words[bit >>> 6] |= 1L << bit;
        }
    }

    boolean mightContain(byte[] key) {
        long hash = Hashing.hash64(key);
        long step = Long.rotateLeft(hash, 32) | 1;
        for (int i = 0; i < HASHES; i++, hash += step) {
            int bit = slot(hash);
            if ((words[bit >>> 6] & (1L << bit)) == 0) {
                return false;
            }
        }
        return true;
    }

    private int slot(long hash) {
        return (int) Long.remainderUnsigned(hash, words.length * 64L);
    }

    int sizeBytes() {
        return words.length * 8;
    }

    void writeTo(ByteBuffer out) {
        for (long w : words) {
            out.putLong(w);
        }
    }
}
