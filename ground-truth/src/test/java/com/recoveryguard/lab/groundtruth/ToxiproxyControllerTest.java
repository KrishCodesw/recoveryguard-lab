package com.recoveryguard.lab.groundtruth;

import com.fasterxml.jackson.databind.JsonNode;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ToxiproxyControllerTest {
    @TempDir
    Path temporaryDirectory;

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
    void removesToxicAndRecordsConfirmedCleanupInFaultEndEvent() throws Exception {
        RunStore.Run run = createRun();
        AtomicBoolean removalAttempted = new AtomicBoolean();
        ToxicRemover remover = (proxy, toxic) -> removalAttempted.set(true);

        AcknowledgementUncertaintyProducer.CleanupResult result =
                AcknowledgementUncertaintyProducer.finishFault(
                        run, remover, "kafka-1", "rg06-test", "record-1",
                        "2026-12-13T00:00:00Z", "proxy-config", true);

        assertTrue(removalAttempted.get());
        assertTrue(result.toxicRemovalConfirmed());
        assertEquals(null, result.failure());
        JsonNode faultEnd = findFaultEnd(run.ledger().readAll());
        assertTrue(faultEnd.path("toxicRemovalConfirmed").asBoolean());
        assertEquals("record-1", faultEnd.path("recordId").asText());
    }

    @Test
    void failedToxicRemovalIsRecordedAndReturnedAsExperimentFailure() throws Exception {
        RunStore.Run run = createRun();
        AtomicBoolean removalAttempted = new AtomicBoolean();
        ToxicRemover remover = (proxy, toxic) -> {
            removalAttempted.set(true);
            throw new IOException("simulated Toxiproxy removal failure");
        };

        AcknowledgementUncertaintyProducer.CleanupResult result =
                AcknowledgementUncertaintyProducer.finishFault(
                        run, remover, "kafka-1", "rg06-test", "record-2",
                        "2026-12-13T00:00:00Z", "proxy-config", true);

        assertTrue(removalAttempted.get());
        assertFalse(result.toxicRemovalConfirmed());
        assertNotNull(result.failure());
        assertEquals("simulated Toxiproxy removal failure", result.failure().getMessage());
        JsonNode faultEnd = findFaultEnd(run.ledger().readAll());
        assertFalse(faultEnd.path("toxicRemovalConfirmed").asBoolean());
        assertEquals(IOException.class.getName(), faultEnd.path("cleanupErrorType").asText());
        assertEquals("simulated Toxiproxy removal failure",
                faultEnd.path("cleanupErrorMessage").asText());
    }

    @Test
    void removesToxicWhenCreationSucceedsButItsHttpResponseIsLost() throws Exception {
        AtomicBoolean toxicCreated = new AtomicBoolean();
        AtomicBoolean removalAttempted = new AtomicBoolean();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/proxies/kafka-1", exchange -> {
            if ("POST".equals(exchange.getRequestMethod())
                    && exchange.getRequestURI().getPath().endsWith("/toxics")) {
                toxicCreated.set(true);
                // Simulate Toxiproxy creating the toxic before the HTTP response is lost.
                exchange.close();
                return;
            }
            if ("DELETE".equals(exchange.getRequestMethod())
                    && exchange.getRequestURI().getPath().endsWith("/toxics/rg06-test")) {
                removalAttempted.set(true);
                exchange.sendResponseHeaders(204, -1);
                exchange.close();
                return;
            }
            exchange.sendResponseHeaders(404, -1);
            exchange.close();
        });
        server.start();
        try {
            ToxiproxyController controller = new ToxiproxyController(
                    "http://127.0.0.1:" + server.getAddress().getPort());
            assertThrows(IOException.class,
                    () -> controller.addDownstreamLatency("kafka-1", "rg06-test", 10_000));
            assertTrue(toxicCreated.get());

            RunStore.Run run = createRun();
            AcknowledgementUncertaintyProducer.CleanupResult result =
                    AcknowledgementUncertaintyProducer.finishFault(
                            run, controller, "kafka-1", "rg06-test", "record-3",
                            "2026-12-13T00:00:00Z", "proxy-config", true);

            assertTrue(removalAttempted.get());
            assertTrue(result.toxicRemovalConfirmed());
            assertEquals(null, result.failure());
            assertTrue(findFaultEnd(run.ledger().readAll())
                    .path("toxicRemovalConfirmed").asBoolean());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void readsAndReturnsTheCompleteProxyConfiguration() throws Exception {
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

    private RunStore.Run createRun() throws IOException {
        return new RunStore(temporaryDirectory).create(
                "rg06-cleanup-" + System.nanoTime(),
                "rg06-test-topic",
                "localhost:29092",
                "RG-06 cleanup unit test",
                false,
                0);
    }

    private static JsonNode findFaultEnd(List<JsonNode> events) {
        return events.stream()
                .filter(event -> event.path("eventType").asText().equals("RG06_FAULT_END"))
                .findFirst()
                .orElseThrow();
    }
}
