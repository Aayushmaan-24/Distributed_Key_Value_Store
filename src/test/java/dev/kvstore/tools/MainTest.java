package dev.kvstore.tools;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.kvstore.server.Cluster;
import dev.kvstore.server.KvServer;
import dev.kvstore.server.ServerOptions;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(180)
class MainTest {
    @TempDir
    Path tmp;

    private static String freeAddress() throws Exception {
        try (ServerSocket s = new ServerSocket(0)) {
            return "localhost:" + s.getLocalPort();
        }
    }

    private static String run(int expectedCode, String spec, String... args) throws Exception {
        List<String> all = new ArrayList<>(List.of(args));
        all.addAll(List.of("--cluster", spec, "--shards", "2"));
        PrintStream stdout = System.out;
        ByteArrayOutputStream captured = new ByteArrayOutputStream();
        System.setOut(new PrintStream(captured, true, StandardCharsets.UTF_8));
        try {
            assertEquals(expectedCode, Main.run(all.toArray(String[]::new)));
        } finally {
            System.setOut(stdout);
        }
        return captured.toString(StandardCharsets.UTF_8);
    }

    @Test
    void clientCommandsAndBenchmark() throws Exception {
        String spec = "1=" + freeAddress();
        try (KvServer server = new KvServer(1, Cluster.parse(spec, 2), tmp, ServerOptions.DEFAULT, t -> {})) {
            assertEquals("OK\n", run(0, spec, "put", "greeting", "hello"));
            assertEquals("hello\n", run(0, spec, "get", "greeting"));
            assertEquals("OK\n", run(0, spec, "delete", "greeting"));
            run(1, spec, "get", "greeting");
            assertTrue(run(0, spec, "status").contains("LEADER"));
            assertTrue(run(0, spec, "bench", "--seconds", "1", "--warmup", "1", "--keys", "500")
                    .contains("closed loop"));
            assertTrue(run(0, spec, "bench", "--seconds", "1", "--warmup", "1", "--keys", "500", "--rate", "500")
                    .contains("open loop"));
        }
        assertTrue(run(0, spec, "status").contains("unreachable"));
    }

    /** Separate processes, SIGKILL, and a check of every acknowledged write. */
    @Test
    void chaosRunLosesNothing() throws Exception {
        String spec = "1=" + freeAddress() + ",2=" + freeAddress() + ",3=" + freeAddress();
        assertTrue(run(0, spec, "chaos", "--seconds", "2").contains("PASS"));
    }

    @Test
    void rejectsBadUsage() {
        for (String[] bad : new String[][] {{}, {"fly"}, {"put", "k"}, {"get"}, {"server", "--id", "9"},
                {"status", "--shards"}}) {
            assertThrows(IllegalArgumentException.class, () -> Main.run(bad));
        }
    }
}
