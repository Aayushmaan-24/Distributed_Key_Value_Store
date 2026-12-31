package dev.kvstore.tools;

import dev.kvstore.client.KvClient;
import dev.kvstore.server.Cluster;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.Random;
import java.util.SplittableRandom;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

/**
 * Load generator.
 *
 * <p>By default it is closed-loop: a fixed number of operations outstanding, as fast as they complete.
 * With --rate it is open-loop: operations start on a fixed schedule and latency counts from the
 * scheduled time, so a stall is charged to every operation it delays.
 */
final class Bench {
    private Bench() {}

    static int run(Args args, Cluster cluster) throws Exception {
        int seconds = args.getInt("seconds", 20);
        int warmup = args.getInt("warmup", 10);
        int concurrency = args.getInt("concurrency", 128);
        int rate = args.getInt("rate", 0);
        int readPercent = args.getInt("reads", 50);
        int keys = args.getInt("keys", 100_000);
        byte[] value = new byte[args.getInt("value-bytes", 100)];
        new Random(1).nextBytes(value);

        try (KvClient client = new KvClient(cluster, Duration.ofSeconds(10))) {
            Semaphore window = new Semaphore(2048);
            CompletableFuture<?>[] load = new CompletableFuture<?>[keys];
            for (int i = 0; i < keys; i++) {
                window.acquire();
                load[i] = client.putAsync(key(i), value).whenComplete((v, e) -> window.release());
            }
            CompletableFuture.allOf(load).join();

            Recorder ignored = new Recorder();
            drive(client, ignored, warmup, concurrency, rate, readPercent, keys, value);
            Recorder r = new Recorder();
            double elapsed = drive(client, r, seconds, concurrency, rate, readPercent, keys, value);
            r.print(elapsed, rate > 0 ? "open loop, " + rate + " ops/s offered"
                    : "closed loop, " + concurrency + " outstanding", readPercent, value.length);
            return r.errors.get() == 0 ? 0 : 1;
        }
    }

    private static byte[] key(int i) {
        return ("key-" + i).getBytes(StandardCharsets.UTF_8);
    }

    private static double drive(KvClient client, Recorder rec, int seconds, int concurrency, int rate,
                                int readPercent, int keys, byte[] value) throws InterruptedException {
        long start = System.nanoTime();
        long end = start + seconds * 1_000_000_000L;
        Semaphore outstanding = new Semaphore(0);
        int issued = 0;
        if (rate > 0) {
            SplittableRandom random = new SplittableRandom(start);
            for (long total = (long) rate * seconds; issued < total; issued++) {
                long due = start + (long) (issued * 1e9 / rate);
                for (long wait; (wait = due - System.nanoTime()) > 0; ) {
                    LockSupport.parkNanos(wait);
                }
                issue(client, random.nextInt(100) < readPercent, random.nextInt(keys), value)
                        .whenComplete((v, e) -> {
                            rec.record(System.nanoTime() - due, e);
                            outstanding.release();
                        });
            }
        } else {
            for (; issued < concurrency; issued++) {
                chain(client, rec, end, readPercent, keys, value, outstanding);
            }
        }
        outstanding.acquire(issued);
        return (System.nanoTime() - start) / 1e9;
    }

    private static void chain(KvClient client, Recorder rec, long end, int readPercent, int keys, byte[] value,
                              Semaphore finished) {
        long begin = System.nanoTime();
        if (begin - end >= 0) {
            finished.release();
            return;
        }
        ThreadLocalRandom random = ThreadLocalRandom.current();
        issue(client, random.nextInt(100) < readPercent, random.nextInt(keys), value).whenComplete((v, e) -> {
            rec.record(System.nanoTime() - begin, e);
            chain(client, rec, end, readPercent, keys, value, finished);
        });
    }

    private static CompletableFuture<?> issue(KvClient client, boolean read, int key, byte[] value) {
        return read ? client.getAsync(key(key)) : client.putAsync(key(key), value);
    }

    private static final class Recorder {
        private final long[] nanos = new long[20_000_000];
        private final AtomicInteger count = new AtomicInteger();
        final AtomicLong errors = new AtomicLong();

        void record(long latency, Throwable error) {
            if (error != null) {
                errors.incrementAndGet();
            }
            int i = count.getAndIncrement();
            if (i < nanos.length) {
                nanos[i] = latency;
            }
        }

        void print(double elapsed, String mode, int readPercent, int valueBytes) {
            int n = Math.min(count.get(), nanos.length);
            long[] sorted = Arrays.copyOf(nanos, n);
            Arrays.sort(sorted);
            System.out.printf("%s, %d%% linearizable reads, %d-byte values%n", mode, readPercent, valueBytes);
            System.out.printf("throughput %,.0f ops/s over %.1f s, %d errors%n", n / elapsed, elapsed, errors.get());
            System.out.printf("latency ms p50 %.2f  p95 %.2f  p99 %.2f  p99.9 %.2f  max %.2f%n", at(sorted, 0.50),
                    at(sorted, 0.95), at(sorted, 0.99), at(sorted, 0.999), at(sorted, 1));
        }

        private static double at(long[] sorted, double q) {
            return sorted.length == 0 ? 0 : sorted[(int) Math.min(sorted.length - 1, q * sorted.length)] / 1e6;
        }
    }
}
