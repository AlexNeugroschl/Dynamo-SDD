package io.dynamo;

import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;

public final class Main {
    private Main() { }
    public static void main(String[] args) throws Exception {
        if (args.length != 2 || !args[0].equals("--config")) {
            System.err.println("Usage: java -jar target/dynamo.jar --config config/node1.json"); System.exit(2);
        }
        var node = new DynamoNode(NodeConfig.load(Path.of(args[1])));
        Runtime.getRuntime().addShutdownHook(new Thread(node::close, "dynamo-shutdown"));
        node.start(); System.out.println("Dynamo " + node.config().id() + " listening at " + node.config().url());
        node.awaitTermination();
    }
}
