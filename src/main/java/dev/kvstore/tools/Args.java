package dev.kvstore.tools;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Splits "--name value" options from positional arguments. */
final class Args {
    final List<String> positional = new ArrayList<>();
    private final Map<String, String> options = new HashMap<>();

    Args(String[] args, int from) {
        for (int i = from; i < args.length; i++) {
            if (!args[i].startsWith("--")) {
                positional.add(args[i]);
            } else if (i + 1 < args.length) {
                options.put(args[i].substring(2), args[++i]);
            } else {
                throw new IllegalArgumentException("missing value for " + args[i]);
            }
        }
    }

    /** Command line first, then environment (KV_NAME), then the default. */
    String get(String name, String fallback) {
        String v = options.get(name);
        if (v == null) {
            v = System.getenv("KV_" + name.toUpperCase().replace('-', '_'));
        }
        if (v == null) {
            v = fallback;
        }
        if (v == null) {
            throw new IllegalArgumentException("missing --" + name);
        }
        return v;
    }

    int getInt(String name, int fallback) {
        return Integer.parseInt(get(name, Integer.toString(fallback)));
    }
}
