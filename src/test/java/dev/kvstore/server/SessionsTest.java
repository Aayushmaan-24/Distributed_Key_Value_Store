package dev.kvstore.server;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class SessionsTest {
    @Test
    void remembersAppliedWritesAcrossEncoding() {
        Sessions s = new Sessions();
        assertTrue(s.touch(1, 1).firstTime(1));
        assertTrue(s.touch(1, 1).firstTime(3)); // out of order is fine
        assertFalse(s.touch(1, 1).firstTime(1));

        Sessions copy = Sessions.decode(s.encode());
        assertFalse(copy.touch(1, 1).firstTime(3));
        assertTrue(copy.touch(1, 1).firstTime(2));
        assertTrue(copy.touch(2, 1).firstTime(3), "clients are independent");
    }

    @Test
    void ignoresWritesTheClientHasGivenUpOn() {
        Sessions s = new Sessions();
        assertTrue(s.touch(1, 10).firstTime(10));
        assertFalse(s.touch(1, 5).firstTime(7), "a late copy of an abandoned write");
    }

    @Test
    void forgetsTheLeastRecentClientInTheSameOrderOnEveryReplica() {
        Sessions a = new Sessions();
        for (long id = 0; id < Sessions.MAX_CLIENTS; id++) {
            a.touch(id, 1).firstTime(1);
        }
        a.touch(0, 1); // client 0 is now recent, client 1 is the oldest
        Sessions b = Sessions.decode(a.encode());
        for (Sessions s : new Sessions[] {a, b}) {
            s.touch(-1, 1);
        }
        assertArrayEquals(a.encode(), b.encode());
        assertFalse(b.touch(0, 1).firstTime(1));
        assertTrue(b.touch(1, 1).firstTime(1));
    }
}
