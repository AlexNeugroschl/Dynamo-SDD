package io.dynamo;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;

class NodeConfigTest {
    /** Every shipped native and container configuration must start a node (the image runs deploy/nodes). */
    @Test void everyShippedConfigurationLoads() throws Exception {
        for (String directory : List.of("config", "deploy/nodes")) {
            List<Path> files;
            try (var listing = Files.list(Path.of(directory))) {
                files = listing.filter(path -> path.toString().endsWith(".json")).toList();
            }
            assertFalse(files.isEmpty(), "no configurations in " + directory);
            for (Path file : files) assertDoesNotThrow(() -> NodeConfig.load(file), file.toString());
        }
    }

    @Test void grafanaLinkMayNameADashboardButPeersMustBeOrigins() {
        assertDoesNotThrow(() -> NodeConfig.validateLink("http://localhost:3000/d/dynamo/dynamo-cluster"));
        assertThrows(IllegalArgumentException.class, () -> NodeConfig.validateLink("http://user:secret@localhost:3000/"));
        assertThrows(IllegalArgumentException.class, () -> NodeConfig.validateLink("javascript:alert(1)"));
        assertThrows(IllegalArgumentException.class, () -> NodeConfig.validateUrl("http://localhost:8081/path"));
    }
}
