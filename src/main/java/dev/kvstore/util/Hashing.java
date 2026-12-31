package dev.kvstore.util;

/** Stable 64-bit hash (FNV-1a with a murmur3 finalizer). Changing it would re-shard existing data. */
public final class Hashing {
    private Hashing() {}

    public static long hash64(byte[] data) {
        long h = 0xcbf29ce484222325L;
        for (byte b : data) {
            h = (h ^ (b & 0xff)) * 0x100000001b3L;
        }
        h ^= h >>> 33;
        h *= 0xff51afd7ed558ccdL;
        h ^= h >>> 33;
        h *= 0xc4ceb9fe1a85ec53L;
        return h ^ (h >>> 33);
    }
}
