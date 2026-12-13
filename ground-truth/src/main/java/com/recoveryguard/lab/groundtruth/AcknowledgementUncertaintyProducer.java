package com.recoveryguard.lab.groundtruth;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.StringSerializer;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * Runs RG-06 by delaying only broker-to-client traffic after a confirmed
 * warm-up write has opened the selected leader connection.
 */
final class AcknowledgementUncertaintyProducer {
    private static final int DEFAULT_PAYLOAD_BYTES = 256;
    private static final long MIN_REQUEST_TIMEOUT_MS = 1_000;
    private static final long MAX_REQUEST_TIMEOUT_MS = 30_000;

    Result run(
            RunStore.Run run,
            String toxiproxyApi,
            long requestTimeoutMs,
            long downstreamLatencyMs,
            int payloadBytes) throws Exception {

        if (requestTimeoutMs < MIN_REQUEST_TIMEOUT_MS || requestTimeoutMs > MAX_REQUEST_TIMEOUT_MS) {
            throw new IllegalArgumentException("requestTimeoutMs must be between 1000 and 30000");
        }
        if (downstreamLatencyMs <= requestTimeoutMs || downstreamLatencyMs > 120_000) {
            throw new IllegalArgumentException(
                    "downstreamLatencyMs must be greater than requestTimeoutMs and no more than 120000");
        }
        if (payloadBytes < 64 || payloadBytes > 1_000_000) {
            throw new IllegalArgumentException("payloadBytes must be between 64 and 1000000");
        }

        if (run.manifest().path("producerIdempotence").asBoolean(true)
                || run.manifest().path("producerRetries").asInt(-1) != 0) {
            throw new IllegalArgumentException(
                    "RG-06 run manifest must declare producerIdempotence=false and producerRetries=0");
        }

        long deliveryTimeoutMs = requestTimeoutMs * 2;
        ToxiproxyController toxiproxy = new ToxiproxyController(toxiproxyApi);
        toxiproxy.awaitReady(Duration.ofSeconds(15));

        Properties properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, run.bootstrapServers());
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "false");
        properties.put(ProducerConfig.RETRIES_CONFIG, "0");
        properties.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "1");
        properties.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, Long.toString(requestTimeoutMs));
        properties.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, Long.toString(deliveryTimeoutMs));
        properties.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, Long.toString(deliveryTimeoutMs));
        properties.put(ProducerConfig.CLIENT_ID_CONFIG, "recoveryguard-rg06-" + run.runId());

        String warmupRecordId = run.runId() + "-warmup-" + UUID.randomUUID();
        String warmupPayload = buildPayload(warmupRecordId, payloadBytes);
        String warmupHash = Hashing.sha256(warmupPayload);
        String uncertainRecordId = run.runId() + "-uncertain-" + UUID.randomUUID();
        String uncertainPayload = buildPayload(uncertainRecordId, payloadBytes);
        String uncertainHash = Hashing.sha256(uncertainPayload);

        String proxyName = null;
        int leaderBrokerId = -1;
        String toxicName = "rg06-" + UUID.randomUUID().toString().replace("-", "");
        boolean toxicInstalled = false;
        boolean faultStartRecorded = false;
        boolean toxicRemovalConfirmed = false;
        String faultStartedAt = null;
        String proxyConfiguration = null;
        boolean uncertainOutcomeRecorded = false;
        boolean timeoutObserved = false;
        KafkaProducer<String, String> producer = null;
        Exception primaryFailure = null;

        try {
            producer = new KafkaProducer<>(properties);
            run.ledger().append("RG06_PRODUCER_CONFIG", Map.of(
                    "acks", "all",
                    "enableIdempotence", false,
                    "retries", 0,
                    "requestTimeoutMs", requestTimeoutMs,
                    "deliveryTimeoutMs", deliveryTimeoutMs,
                    "maxInFlightRequestsPerConnection", 1,
                    "faultListenerBootstrapServers", run.bootstrapServers()));

            appendIntent(run, warmupRecordId, warmupHash, payloadBytes);
            var warmupMetadata = producer.send(
                    new ProducerRecord<>(run.topic(), warmupRecordId, warmupPayload))
                    .get(deliveryTimeoutMs + 5_000, TimeUnit.MILLISECONDS);
            run.ledger().append("ACK_CONFIRMED", Map.of(
                    "recordId", warmupRecordId,
                    "topic", warmupMetadata.topic(),
                    "partition", warmupMetadata.partition(),
                    "offset", warmupMetadata.offset(),
                    "timestamp", warmupMetadata.timestamp(),
                    "payloadSha256", warmupHash));

            List<PartitionInfo> partitions = producer.partitionsFor(run.topic());
            if (partitions.size() != 1) {
                throw new IOException("RG-06 requires exactly one partition; found " + partitions.size());
            }
            if (partitions.get(0).leader() == null) {
                throw new IOException("RG-06 topic has no current leader");
            }

            leaderBrokerId = partitions.get(0).leader().id();
            if (leaderBrokerId < 1 || leaderBrokerId > 3) {
                throw new IOException("RG-06 Lab has no proxy for broker ID " + leaderBrokerId);
            }
            proxyName = "kafka-" + leaderBrokerId;

            appendIntent(run, uncertainRecordId, uncertainHash, payloadBytes);
            proxyConfiguration = toxiproxy.describeProxy(proxyName);
            faultStartedAt = Instant.now().toString();
            run.ledger().append("RG06_FAULT_START", Map.ofEntries(
                    Map.entry("recordId", uncertainRecordId),
                    Map.entry("targetBrokerId", leaderBrokerId),
                    Map.entry("proxyName", proxyName),
                    Map.entry("proxyConfiguration", proxyConfiguration),
                    Map.entry("toxicName", toxicName),
                    Map.entry("toxicType", "latency"),
                    Map.entry("toxicStream", "downstream"),
                    Map.entry("toxicToxicity", 1.0),
                    Map.entry("downstreamLatencyMs", downstreamLatencyMs),
                    Map.entry("downstreamJitterMs", 0),
                    Map.entry("producerRequestTimeoutMs", requestTimeoutMs),
                    Map.entry("startedAt", faultStartedAt),
                    Map.entry("activationState", "REQUESTED")));
            faultStartRecorded = true;

            // Set this before the request. The API may create the toxic even if
            // the client loses the HTTP response, so cleanup must still run.
            toxicInstalled = true;
            toxiproxy.addDownstreamLatency(proxyName, toxicName, downstreamLatencyMs);
            run.ledger().append("RG06_FAULT_ACTIVATED", Map.of(
                    "recordId", uncertainRecordId,
                    "proxyName", proxyName,
                    "toxicName", toxicName,
                    "activatedAt", Instant.now().toString()));

            try {
                var metadata = producer.send(
                        new ProducerRecord<>(run.topic(), uncertainRecordId, uncertainPayload))
                        .get(deliveryTimeoutMs + 5_000, TimeUnit.MILLISECONDS);
                run.ledger().append("ACK_CONFIRMED", Map.of(
                        "recordId", uncertainRecordId,
                        "topic", metadata.topic(),
                        "partition", metadata.partition(),
                        "offset", metadata.offset(),
                        "timestamp", metadata.timestamp(),
                        "payloadSha256", uncertainHash));
                run.ledger().append("RG06_UNEXPECTED_ACK", Map.of(
                        "recordId", uncertainRecordId,
                        "details", "The producer received an acknowledgement while the downstream latency toxic was active."));
            } catch (ExecutionException exception) {
                Throwable cause = rootCause(exception);
                String errorType = cause.getClass().getName();
                String errorMessage = safeMessage(cause);
                run.ledger().append("OUTCOME_UNKNOWN", Map.of(
                        "recordId", uncertainRecordId,
                        "topic", run.topic(),
                        "payloadSha256", uncertainHash,
                        "errorType", errorType,
                        "errorMessage", errorMessage,
                        "proxyName", proxyName,
                        "toxicName", toxicName));
                uncertainOutcomeRecorded = true;
                timeoutObserved = cause instanceof TimeoutException;
                if (!timeoutObserved) {
                    throw new IOException("RG-06 expected a producer TimeoutException but received "
                            + errorType + ": " + errorMessage, exception);
                }
            } catch (java.util.concurrent.TimeoutException exception) {
                run.ledger().append("OUTCOME_UNKNOWN", Map.of(
                        "recordId", uncertainRecordId,
                        "topic", run.topic(),
                        "payloadSha256", uncertainHash,
                        "errorType", exception.getClass().getName(),
                        "errorMessage", safeMessage(exception),
                        "proxyName", proxyName,
                        "toxicName", toxicName));
                uncertainOutcomeRecorded = true;
                throw new IOException("The RG-06 producer future did not complete within the experiment deadline",
                        exception);
            }
        } catch (Exception exception) {
            primaryFailure = exception;
        } finally {
            if (faultStartRecorded) {
                CleanupResult cleanup = finishFault(
                        run, toxiproxy, proxyName, toxicName, uncertainRecordId,
                        faultStartedAt, proxyConfiguration, toxicInstalled);
                toxicRemovalConfirmed = cleanup.toxicRemovalConfirmed();
                if (cleanup.failure() != null) {
                    if (primaryFailure == null) {
                        primaryFailure = new IOException(
                                "RG-06 fault cleanup was not confirmed", cleanup.failure());
                    } else {
                        primaryFailure.addSuppressed(cleanup.failure());
                    }
                }
            }
            if (producer != null) {
                try {
                    producer.close(Duration.ofSeconds(5));
                } catch (RuntimeException closeException) {
                    if (primaryFailure == null) {
                        primaryFailure = new IOException("Could not close RG-06 producer", closeException);
                    } else {
                        primaryFailure.addSuppressed(closeException);
                    }
                }
            }
        }

        if (primaryFailure != null) {
            if (uncertainOutcomeRecorded) {
                run.ledger().append("RG06_EXPERIMENT_END", Map.of(
                        "recordId", uncertainRecordId,
                        "result", "FAILED",
                        "timeoutObserved", timeoutObserved,
                        "details", safeMessage(primaryFailure)));
            }
            throw primaryFailure;
        }

        if (!uncertainOutcomeRecorded || !timeoutObserved) {
            run.ledger().append("RG06_EXPERIMENT_END", Map.of(
                    "recordId", uncertainRecordId,
                    "result", "ACKNOWLEDGED_UNEXPECTEDLY",
                    "timeoutObserved", false));
            return new Result(run.runId(), warmupRecordId, uncertainRecordId,
                    "ACKNOWLEDGED", -1, proxyName, requestTimeoutMs,
                    downstreamLatencyMs, false);
        }

        run.ledger().append("RG06_EXPERIMENT_END", Map.of(
                "recordId", uncertainRecordId,
                "result", "OUTCOME_UNKNOWN",
                "timeoutObserved", true));

        run.ledger().append("PRODUCE_BATCH_COMPLETED", Map.of(
                "requestedCount", 2,
                "confirmedCount", 1,
                "unknownCount", 1,
                "completedAt", Instant.now().toString()));

        return new Result(run.runId(), warmupRecordId, uncertainRecordId,
                "UNKNOWN", leaderBrokerId, proxyName,
                requestTimeoutMs, downstreamLatencyMs, true);
    }

    static CleanupResult finishFault(
            RunStore.Run run,
            ToxicRemover controller,
            String proxyName,
            String toxicName,
            String recordId,
            String startedAt,
            String proxyConfiguration,
            boolean removalRequired) {
        boolean removalConfirmed = !removalRequired;
        Exception failure = null;
        if (removalRequired) {
            try {
                controller.removeToxic(proxyName, toxicName);
                removalConfirmed = true;
            } catch (Exception exception) {
                failure = exception;
            }
        }

        Map<String, Object> fields = new HashMap<>();
        fields.put("recordId", recordId);
        fields.put("proxyName", proxyName);
        fields.put("toxicName", toxicName);
        fields.put("startedAt", startedAt);
        fields.put("endedAt", Instant.now().toString());
        fields.put("toxicRemovalConfirmed", removalConfirmed);
        fields.put("proxyConfiguration", proxyConfiguration);
        if (failure != null) {
            fields.put("cleanupErrorType", failure.getClass().getName());
            fields.put("cleanupErrorMessage", safeMessage(failure));
        }

        try {
            run.ledger().append("RG06_FAULT_END", fields);
        } catch (IOException ledgerException) {
            if (failure == null) {
                failure = ledgerException;
            } else {
                failure.addSuppressed(ledgerException);
            }
        }
        return new CleanupResult(removalConfirmed, failure);
    }

    record CleanupResult(boolean toxicRemovalConfirmed, Exception failure) {
    }

    private static void appendIntent(
            RunStore.Run run, String recordId, String payloadHash, int payloadBytes) throws IOException {
        run.ledger().append("SEND_INTENT", Map.of(
                "recordId", recordId,
                "topic", run.topic(),
                "key", recordId,
                "payloadSha256", payloadHash,
                "payloadBytes", payloadBytes));
    }

    private static String buildPayload(String recordId, int totalBytes) {
        String prefix = "recoveryguard-rg06|" + recordId + "|";
        StringBuilder builder = new StringBuilder(prefix);
        while (builder.length() < totalBytes) {
            builder.append('x');
        }
        return builder.substring(0, totalBytes);
    }

    private static Throwable rootCause(Throwable throwable) {
        Throwable current = throwable;
        while (current.getCause() != null && current.getCause() != current) {
            current = current.getCause();
        }
        return current;
    }

    private static String safeMessage(Throwable throwable) {
        String message = throwable.getMessage();
        if (message == null) {
            return "";
        }
        return message.length() > 1000 ? message.substring(0, 1000) : message;
    }

    record Result(
            String runId,
            String warmupRecordId,
            String uncertainRecordId,
            String producerOutcome,
            int leaderBrokerId,
            String proxyName,
            long requestTimeoutMs,
            long downstreamLatencyMs,
            boolean expectedTimeoutObserved) {
    }
}
