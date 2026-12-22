package io.dynamo;

import java.nio.file.Path;
import java.util.List;

/** Child-JVM fixture: halt deliberately bypasses close and shutdown hooks. */
public final class CrashProcess {
    private CrashProcess() {}

    public static void main(String[] args) throws Exception {
        Metrics metrics = new Metrics("crash-child", -1);
        Store store = new RocksStore(Path.of(args[0]), 16, metrics);
        long counter = store.nextCounter("crash-key", 0);
        VersionedValue value = new VersionedValue(new byte[]{7, 0, -1},
                VectorClock.empty().increment("child", counter, 1, 10), 1, "child");
        store.write(3, "crash-key", List.of(value), args[1].equals("durable"));
        System.out.println("ACKNOWLEDGED " + counter);
        System.out.flush();
        Runtime.getRuntime().halt(0);
    }
}
