package dev.kvstore.storage;

import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.PriorityQueue;

/** Merges sorted sources, listed newest first, keeping only the newest version of each key. */
final class MergingIterator implements Iterator<Map.Entry<byte[], byte[]>> {
    private static final class Head {
        final int priority;
        final Iterator<Map.Entry<byte[], byte[]>> rest;
        Map.Entry<byte[], byte[]> entry;

        Head(int priority, Iterator<Map.Entry<byte[], byte[]>> rest) {
            this.priority = priority;
            this.rest = rest;
            this.entry = rest.next();
        }
    }

    private final PriorityQueue<Head> heads = new PriorityQueue<>((a, b) -> {
        int c = Arrays.compareUnsigned(a.entry.getKey(), b.entry.getKey());
        return c != 0 ? c : Integer.compare(a.priority, b.priority);
    });
    private final boolean dropTombstones;
    private Map.Entry<byte[], byte[]> next;

    MergingIterator(List<Iterator<Map.Entry<byte[], byte[]>>> newestFirst, boolean dropTombstones) {
        this.dropTombstones = dropTombstones;
        for (int i = 0; i < newestFirst.size(); i++) {
            if (newestFirst.get(i).hasNext()) {
                heads.add(new Head(i, newestFirst.get(i)));
            }
        }
        advance();
    }

    private void advance() {
        do {
            next = heads.isEmpty() ? null : heads.peek().entry;
            while (next != null && !heads.isEmpty()
                    && Arrays.equals(heads.peek().entry.getKey(), next.getKey())) {
                Head h = heads.poll();
                if (h.rest.hasNext()) {
                    h.entry = h.rest.next();
                    heads.add(h);
                }
            }
        } while (next != null && dropTombstones && next.getValue() == LsmStore.TOMBSTONE);
    }

    @Override
    public boolean hasNext() {
        return next != null;
    }

    @Override
    public Map.Entry<byte[], byte[]> next() {
        if (next == null) {
            throw new NoSuchElementException();
        }
        Map.Entry<byte[], byte[]> result = next;
        advance();
        return result;
    }
}
