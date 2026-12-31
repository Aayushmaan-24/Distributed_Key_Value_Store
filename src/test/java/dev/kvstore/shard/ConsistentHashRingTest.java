package dev.kvstore.shard;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class ConsistentHashRingTest {
    private static byte[] key(int i) {
        return ("user:" + i).getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void spreadsKeysEvenly() {
        int shards = 5;
        int[] count = new int[shards];
        ConsistentHashRing ring = ConsistentHashRing.ofShards(shards);
        for (int i = 0; i < 100_000; i++) {
            count[ring.shardFor(key(i))]++;
        }
        for (int c : count) {
            assertTrue(c > 15_000 && c < 25_000, "expected about 20000 keys per shard, got " + c);
        }
    }

    @Test
    void addingAShardOnlyMovesKeysToIt() {
        ConsistentHashRing before = ConsistentHashRing.ofShards(4);
        ConsistentHashRing after = ConsistentHashRing.ofShards(5);
        int moved = 0;
        for (int i = 0; i < 50_000; i++) {
            int was = before.shardFor(key(i));
            int is = after.shardFor(key(i));
            if (was != is) {
                assertEquals(4, is);
                moved++;
            }
        }
        assertTrue(moved > 6_000 && moved < 14_000, "about a fifth should move, got " + moved);
        after.remove(4);
        for (int i = 0; i < 1000; i++) {
            assertEquals(before.shardFor(key(i)), after.shardFor(key(i)));
        }
    }

    @Test
    void emptyRingIsAnError() {
        assertThrows(IllegalStateException.class, () -> new ConsistentHashRing(8).shardFor(key(1)));
    }
}
