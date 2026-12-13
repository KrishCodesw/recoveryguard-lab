package com.recoveryguard.lab.groundtruth;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.regex.Pattern;

/**
 * Small HTTP client for the Lab's Toxiproxy instance.
 *
 * <p>The Lab uses a downstream latency toxic to delay broker-to-producer
 * responses on one broker path. The ProduceRequest path remains available.</p>
 */
final class ToxiproxyController implements ToxicRemover {
    private static final Pattern SAFE_NAME = Pattern.compile("[A-Za-z0-9._-]{1,80}");

    private final URI baseUri;
    private final HttpClient client;

    ToxiproxyController(String apiUrl) {
        if (apiUrl == null || apiUrl.isBlank()) {
            throw new IllegalArgumentException("Toxiproxy API URL is required");
        }
        String normalized = apiUrl.endsWith("/") ? apiUrl.substring(0, apiUrl.length() - 1) : apiUrl;
        this.baseUri = URI.create(normalized);
        this.client = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(3))
                .build();
    }

    void awaitReady(Duration timeout) throws IOException, InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        IOException lastFailure = null;
        while (System.nanoTime() < deadline) {
            HttpRequest request = HttpRequest.newBuilder(baseUri.resolve("/version"))
                    .timeout(Duration.ofSeconds(2))
                    .GET()
                    .build();
            try {
                HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
                if (response.statusCode() >= 200 && response.statusCode() < 300) {
                    return;
                }
                lastFailure = new IOException("Toxiproxy readiness returned HTTP " + response.statusCode());
            } catch (java.net.http.HttpTimeoutException | java.net.ConnectException exception) {
                lastFailure = new IOException("Toxiproxy API is not ready", exception);
            }
            Thread.sleep(200);
        }
        throw new IOException("Toxiproxy did not become ready within " + timeout, lastFailure);
    }

    String describeProxy(String proxyName) throws IOException, InterruptedException {
        requireSafeName(proxyName, "proxyName");
        HttpRequest request = HttpRequest.newBuilder(proxyUri(proxyName, ""))
                .timeout(Duration.ofSeconds(5))
                .GET()
                .build();
        HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
        requireSuccess(response, "read proxy configuration");
        return response.body();
    }

    void addDownstreamLatency(String proxyName, String toxicName, long latencyMs)
            throws IOException, InterruptedException {
        requireSafeName(proxyName, "proxyName");
        requireSafeName(toxicName, "toxicName");
        if (latencyMs < 1 || latencyMs > 120_000) {
            throw new IllegalArgumentException("latencyMs must be between 1 and 120000");
        }

        String body = """
                {
                  "name": "%s",
                  "type": "latency",
                  "stream": "downstream",
                  "toxicity": 1.0,
                  "attributes": {
                    "latency": %d,
                    "jitter": 0
                  }
                }
                """.formatted(toxicName, latencyMs);

        HttpRequest request = HttpRequest.newBuilder(proxyUri(proxyName, "/toxics"))
                .timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
        requireSuccess(response, "add downstream latency toxic");
    }

    public void removeToxic(String proxyName, String toxicName) throws IOException, InterruptedException {
        requireSafeName(proxyName, "proxyName");
        requireSafeName(toxicName, "toxicName");
        HttpRequest request = HttpRequest.newBuilder(proxyUri(proxyName, "/toxics/" + toxicName))
                .timeout(Duration.ofSeconds(5))
                .DELETE()
                .build();
        HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() == 404) {
            return;
        }
        requireSuccess(response, "remove downstream latency toxic");
    }

    private URI proxyUri(String proxyName, String suffix) {
        return baseUri.resolve("/proxies/" + proxyName + suffix);
    }

    private static void requireSafeName(String value, String field) {
        if (value == null || !SAFE_NAME.matcher(value).matches()) {
            throw new IllegalArgumentException(field + " is invalid");
        }
    }

    private static void requireSuccess(HttpResponse<String> response, String action) throws IOException {
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new IOException("Toxiproxy could not " + action + ": HTTP "
                    + response.statusCode() + " " + response.body());
        }
    }
}
