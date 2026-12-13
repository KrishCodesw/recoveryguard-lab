package com.recoveryguard.lab.groundtruth;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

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
