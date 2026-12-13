package com.recoveryguard.lab.groundtruth;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ToxiproxyControllerTest {

    @Test
    void rejectsBlankApiUrl() {
        assertThrows(IllegalArgumentException.class, () -> new ToxiproxyController(" "));
    }

    @Test
    void rejectsUnsafeProxyNamesBeforeSendingARequest() {
        ToxiproxyController controller = new ToxiproxyController("http://127.0.0.1:1");

        assertThrows(IllegalArgumentException.class,
                () -> controller.addDownstreamLatency("../kafka-1", "rg06-test", 10_000));
    }

    @Test
    void rejectsUnsafeToxicNamesBeforeSendingARequest() {
        ToxiproxyController controller = new ToxiproxyController("http://127.0.0.1:1");

        assertThrows(IllegalArgumentException.class,
                () -> controller.removeToxic("kafka-1", "../toxic"));
    }

    @Test
    void requiresDownstreamLatencyToExceedZeroAndFitConfiguredLimit() {
        ToxiproxyController controller = new ToxiproxyController("http://127.0.0.1:1");

        assertThrows(IllegalArgumentException.class,
                () -> controller.addDownstreamLatency("kafka-1", "rg06-test", 0));
        assertThrows(IllegalArgumentException.class,
                () -> controller.addDownstreamLatency("kafka-1", "rg06-test", 120_001));
    }
    @Test
    void cleanupAttemptsToxicRemoval() {
        class RecordingController extends ToxiproxyController {
            private boolean removalAttempted;

            RecordingController() {
                super("http://127.0.0.1:1");
            }

            @Override
            void removeToxic(String proxyName, String toxicName) {
                removalAttempted = true;
            }
        }
        RecordingController controller = new RecordingController();

        assertNull(AcknowledgementUncertaintyProducer.attemptToxicRemoval(
                controller, "kafka-1", "rg06-test"));
        assertTrue(controller.removalAttempted);
    }

    @Test
    void cleanupReturnsRemovalFailureForTheExperimentToReport() {
        class FailingController extends ToxiproxyController {
            private boolean removalAttempted;

            FailingController() {
                super("http://127.0.0.1:1");
            }

            @Override
            void removeToxic(String proxyName, String toxicName) throws IOException {
                removalAttempted = true;
                throw new IOException("simulated Toxiproxy removal failure");
            }
        }
        FailingController controller = new FailingController();

        Exception failure = AcknowledgementUncertaintyProducer.attemptToxicRemoval(
                controller, "kafka-1", "rg06-test");

        assertTrue(controller.removalAttempted);
        assertNotNull(failure);
        assertEquals("simulated Toxiproxy removal failure", failure.getMessage());
    }

    @Test
    void readsAndReturnsTheCompleteProxyConfiguration() throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        String configuration = """
                {"name":"kafka-1","listen":"0.0.0.0:8666","upstream":"kafka-1:29093","enabled":true}
                """.trim();
        server.createContext("/proxies/kafka-1", exchange -> {
            byte[] body = configuration.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            try (var output = exchange.getResponseBody()) {
                output.write(body);
            }
        });
        server.start();
        try {
            ToxiproxyController controller = new ToxiproxyController(
                    "http://127.0.0.1:" + server.getAddress().getPort());
            assertEquals(configuration, controller.describeProxy("kafka-1"));
        } finally {
            server.stop(0);
        }
    }
}
