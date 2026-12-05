package com.recoveryguard.lab.groundtruth;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

final class RecordVerifier {
    private static final Duration POLL_INTERVAL = Duration.ofMillis(500);

    VerificationResult verify(RunStore.Run run, Path reportPath, long timeoutMs) throws Exception {
        return verify(run, reportPath, null, timeoutMs);
    }

    VerificationResult verify(
            RunStore.Run run, Path reportPath, Path evidenceBundlePath, long timeoutMs) throws Exception {
        if (timeoutMs < 1_000 || timeoutMs > 900_000) {
            throw new IllegalArgumentException("timeoutMs must be between 1000 and 900000");
        }

        EventLedger.Snapshot ledgerSnapshot = run.ledger().readSnapshot();
        List<JsonNode> events = ledgerSnapshot.events();
        Map<String, String> intentHashes = new HashMap<>();
        Map<String, JsonNode> confirmedAcks = new HashMap<>();
        Set<String> unknownOutcomes = new HashSet<>();
        Set<String> failedOutcomes = new HashSet<>();

        for (JsonNode event : events) {
            String id = event.path("recordId").asText("");
            switch (event.path("eventType").asText()) {
                case "SEND_INTENT" -> {
                    if (id.isBlank()) {
                        throw new IOException("SEND_INTENT has no recordId");
                    }
                    String hash = event.path("payloadSha256").asText("");
                    if (!hash.matches("[0-9a-f]{64}")) {
                        throw new IOException("SEND_INTENT has an invalid payload hash: " + id);
                    }
                    if (intentHashes.putIfAbsent(id, hash) != null) {
                        throw new IOException("Duplicate SEND_INTENT for recordId " + id);
                    }
                }
                case "ACK_CONFIRMED" -> {
                    if (id.isBlank()) {
                        throw new IOException("ACK_CONFIRMED has no recordId");
                    }
                    confirmedAcks.putIfAbsent(id, event);
                }
                case "OUTCOME_UNKNOWN" -> {
                    if (id.isBlank()) {
                        throw new IOException("OUTCOME_UNKNOWN has no recordId");
                    }
                    unknownOutcomes.add(id);
                }
                case "SEND_ERROR" -> {
                    if (id.isBlank()) {
                        throw new IOException("SEND_ERROR has no recordId");
                    }
                    failedOutcomes.add(id);
                }
                default -> {
                    // Run, producer batch, and failure-injector events are not record outcomes.
                }
            }
        }

        for (Map.Entry<String, JsonNode> ackEntry : confirmedAcks.entrySet()) {
            String id = ackEntry.getKey();
            JsonNode ack = ackEntry.getValue();
            if (!intentHashes.containsKey(id)) {
                throw new IOException("ACK_CONFIRMED has no matching SEND_INTENT: " + id);
            }
            if (!intentHashes.get(id).equals(ack.path("payloadSha256").asText())) {
                throw new IOException("ACK_CONFIRMED payload hash does not match SEND_INTENT: " + id);
            }
            if (!run.topic().equals(ack.path("topic").asText())) {
                throw new IOException("ACK_CONFIRMED topic does not match run topic: " + id);
            }
            if (ack.path("partition").asInt(-1) < 0 || ack.path("offset").asLong(-1) < 0) {
                throw new IOException("ACK_CONFIRMED has invalid partition or offset: " + id);
            }
        }
        for (String id : unknownOutcomes) {
            if (!intentHashes.containsKey(id)) {
                throw new IOException("OUTCOME_UNKNOWN has no matching SEND_INTENT: " + id);
            }
        }
        for (String id : failedOutcomes) {
            if (!intentHashes.containsKey(id)) {
                throw new IOException("SEND_ERROR has no matching SEND_INTENT: " + id);
            }
        }

        int contradictoryOutcomes = countContradictoryProducerOutcomes(events);

        Map<String, List<ObservedRecord>> observedById = scanTopic(run, timeoutMs);
        boolean scanComplete = observedById != null;
        if (!scanComplete) {
            observedById = Map.of();
        }
        if (evidenceBundlePath != null) {
            String clusterId = readClusterId(run, timeoutMs);
            writeEvidenceBundle(
                    run,
                    evidenceBundlePath,
                    events,
                    intentHashes,
                    confirmedAcks,
                    unknownOutcomes,
                    failedOutcomes,
                    observedById,
                    scanComplete,
                    clusterId,
                    ledgerSnapshot.sha256());
        }

        int confirmedCount = confirmedAcks.size();
        int preservedCount = 0;
        int missingCount = 0;
        int payloadMismatchCount = 0;
        int locationMismatchCount = 0;
        int duplicateRecordIdCount = 0;
        int unknownFoundCount = 0;
        int unknownMissingCount = 0;
        int unresolvedIntentFoundCount = 0;
        int unresolvedIntentMissingCount = 0;
        int untrackedRecordCount = 0;

        Set<String> allLedgerIds = new HashSet<>(intentHashes.keySet());
        for (List<ObservedRecord> records : observedById.values()) {
            if (records.size() > 1) {
                duplicateRecordIdCount++;
            }
        }

        for (Map.Entry<String, JsonNode> ackEntry : confirmedAcks.entrySet()) {
            String id = ackEntry.getKey();
            JsonNode expected = ackEntry.getValue();
            List<ObservedRecord> actual = observedById.getOrDefault(id, List.of());
            if (actual.isEmpty()) {
                missingCount++;
                continue;
            }

            String expectedHash = expected.path("payloadSha256").asText("");
            int expectedPartition = expected.path("partition").asInt(-1);
            long expectedOffset = expected.path("offset").asLong(-1);
            boolean matchingPayload = actual.stream()
                    .anyMatch(record -> record.payloadSha256().equals(expectedHash));
            if (!matchingPayload) {
                payloadMismatchCount++;
                continue;
            }
            boolean matchingLocation = actual.stream().anyMatch(record ->
                    record.payloadSha256().equals(expectedHash)
                            && record.partition() == expectedPartition
                            && record.offset() == expectedOffset);
            if (!matchingLocation) {
                locationMismatchCount++;
                continue;
            }
            preservedCount++;
        }

        for (String id : unknownOutcomes) {
            if (confirmedAcks.containsKey(id) || failedOutcomes.contains(id)) {
                continue;
            }
            List<ObservedRecord> actual = observedById.getOrDefault(id, List.of());
            if (actual.isEmpty()) {
                unknownMissingCount++;
            } else if (actual.stream().noneMatch(
                    record -> record.payloadSha256().equals(intentHashes.get(id)))) {
                payloadMismatchCount++;
            } else {
                unknownFoundCount++;
            }
        }

        int rejectedRecordFoundCount = countReadbackMatchesRejectedOutcome(failedOutcomes, observedById);

        for (String id : intentHashes.keySet()) {
            if (!confirmedAcks.containsKey(id)
                    && !unknownOutcomes.contains(id)
                    && !failedOutcomes.contains(id)) {
                List<ObservedRecord> actual = observedById.getOrDefault(id, List.of());
                if (actual.isEmpty()) {
                    unresolvedIntentMissingCount++;
                } else if (actual.stream().noneMatch(
                        record -> record.payloadSha256().equals(intentHashes.get(id)))) {
                    payloadMismatchCount++;
                } else {
                    unresolvedIntentFoundCount++;
                }
            }
        }

        for (Map.Entry<String, List<ObservedRecord>> entry : observedById.entrySet()) {
            if (!allLedgerIds.contains(entry.getKey())) {
                untrackedRecordCount += entry.getValue().size();
            }
        }

        String status;
        if (!scanComplete) {
            status = "INCOMPLETE";
        } else if (missingCount > 0 || payloadMismatchCount > 0
                || locationMismatchCount > 0 || duplicateRecordIdCount > 0
                || rejectedRecordFoundCount > 0 || untrackedRecordCount > 0) {
            status = "INTEGRITY_FAILURE";
        } else if (contradictoryOutcomes > 0 || unknownFoundCount > 0 || unknownMissingCount > 0
                || unresolvedIntentFoundCount > 0 || unresolvedIntentMissingCount > 0) {
            status = "INCONCLUSIVE";
        } else if (confirmedCount == 0) {
            status = "INCOMPLETE";
        } else {
            status = "PASS";
        }

        ObjectNode report = JsonSupport.MAPPER.createObjectNode();
        report.put("schemaVersion", 1);
        report.put("runId", run.runId());
        report.put("topic", run.topic());
        report.put("verifiedAt", Instant.now().toString());
        report.put("status", status);
        report.put("scanComplete", scanComplete);
        report.put("confirmedWrites", confirmedCount);
        report.put("preservedWrites", scanComplete ? preservedCount : 0);
        report.put("missingConfirmedWrites", scanComplete ? missingCount : 0);
        report.put("payloadMismatches", scanComplete ? payloadMismatchCount : 0);
        report.put("locationMismatches", scanComplete ? locationMismatchCount : 0);
        report.put("duplicateRecordIds", scanComplete ? duplicateRecordIdCount : 0);
        report.put("unknownOutcomesFound", scanComplete ? unknownFoundCount : 0);
        report.put("unknownOutcomesMissing", scanComplete ? unknownMissingCount : 0);
        report.put("unresolvedIntentsFound", scanComplete ? unresolvedIntentFoundCount : 0);
        report.put("unresolvedIntentsMissing", scanComplete ? unresolvedIntentMissingCount : 0);
        report.put("contradictoryProducerOutcomes", contradictoryOutcomes);
        report.put("rejectedOutcomesFoundInReadback", scanComplete ? rejectedRecordFoundCount : 0);
        report.put("untrackedRecords", scanComplete ? untrackedRecordCount : 0);
        report.put("consumerGroupJoined", false);
        report.put("offsetsCommitted", false);
        report.put("isolationLevel", "read_uncommitted");

        if (reportPath != null) {
            Path absoluteReportPath = reportPath.toAbsolutePath().normalize();
            if (absoluteReportPath.startsWith(run.directory())) {
                throw new IllegalArgumentException("Write the verification report outside the run directory");
            }
            Path parent = absoluteReportPath.getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            Files.writeString(
                    absoluteReportPath,
                    JsonSupport.MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(report)
                            + System.lineSeparator(),
                    StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE_NEW,
                    StandardOpenOption.WRITE
            );
        }

        return new VerificationResult(status, report);
    }

    private String readClusterId(RunStore.Run run, long timeoutMs) throws Exception {
        Properties properties = new Properties();
        properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, run.bootstrapServers());
        try (AdminClient admin = AdminClient.create(properties)) {
            String clusterId = admin.describeCluster().clusterId()
                    .get(timeoutMs, TimeUnit.MILLISECONDS);
            if (clusterId == null || clusterId.isBlank()) {
                throw new IOException("Kafka did not return a cluster ID");
            }
            return clusterId;
        }
    }

    private void writeEvidenceBundle(
            RunStore.Run run,
            Path bundlePath,
            List<JsonNode> events,
            Map<String, String> intentHashes,
            Map<String, JsonNode> confirmedAcks,
            Set<String> unknownOutcomes,
            Set<String> failedOutcomes,
            Map<String, List<ObservedRecord>> observedById,
            boolean scanComplete,
            String clusterId,
            String ledgerHash) throws Exception {

        Path absolutePath = resolveEvidenceBundlePath(bundlePath, run.directory());

        ObjectNode bundle = createEvidenceBundle(
                run.runId(),
                clusterId,
                ledgerHash,
                events,
                intentHashes,
                confirmedAcks,
                unknownOutcomes,
                failedOutcomes,
                observedById,
                scanComplete);

        Files.writeString(
                absolutePath,
                JsonSupport.MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(bundle)
                        + System.lineSeparator(),
                StandardCharsets.UTF_8,
                StandardOpenOption.CREATE_NEW,
                StandardOpenOption.WRITE);
    }

    static Path resolveEvidenceBundlePath(Path bundlePath, Path runDirectory) throws IOException {
        if (bundlePath == null || runDirectory == null) {
            throw new IllegalArgumentException("bundlePath and runDirectory are required");
        }
        Path requestedPath = bundlePath.toAbsolutePath().normalize();
        Path realRunDirectory = runDirectory.toRealPath();
        Path parent = requestedPath.getParent();
        if (parent == null) {
            parent = Path.of(".").toAbsolutePath().normalize();
        }
        Files.createDirectories(parent);
        Path realParent = parent.toRealPath();
        Path fileName = requestedPath.getFileName();
        if (fileName == null) {
            throw new IllegalArgumentException("Evidence bundle path must identify a file");
        }
        Path absolutePath = realParent.resolve(fileName).normalize();
        if (absolutePath.startsWith(realRunDirectory)) {
            throw new IllegalArgumentException("Write the evidence bundle outside the run directory");
        }
        return absolutePath;
    }

    static ObjectNode createEvidenceBundle(
            String runId,
            String clusterId,
            String ledgerHash,
            List<JsonNode> events,
            Map<String, String> intentHashes,
            Map<String, JsonNode> confirmedAcks,
            Set<String> unknownOutcomes,
            Set<String> failedOutcomes,
            Map<String, List<ObservedRecord>> observedById,
            boolean scanComplete) {

        if (runId == null || runId.isBlank()
                || clusterId == null || clusterId.isBlank()
                || ledgerHash == null || !ledgerHash.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("runId, clusterId, and ledgerHash are required");
        }

        Map<String, Integer> outcomeCounts = new HashMap<>();
        for (JsonNode event : events) {
            String type = event.path("eventType").asText();
            if (type.equals("ACK_CONFIRMED")
                    || type.equals("OUTCOME_UNKNOWN")
                    || type.equals("SEND_ERROR")) {
                String recordId = event.path("recordId").asText();
                if (!recordId.isBlank()) {
                    outcomeCounts.merge(recordId, 1, Integer::sum);
                }
            }
        }

        ObjectNode bundle = JsonSupport.MAPPER.createObjectNode();
        bundle.put("schemaVersion", 1);
        bundle.put("clusterId", clusterId);
        bundle.put("runId", runId);

        ObjectNode producerSource = bundle.putObject("producerAcknowledgements");
        producerSource.put("sourceId", "producer-ledger:sha256:" + ledgerHash);
        producerSource.put("complete", true);
        ArrayNode outcomes = producerSource.putArray("outcomes");

        for (Map.Entry<String, String> intent : new java.util.TreeMap<>(intentHashes).entrySet()) {
            String recordId = intent.getKey();
            JsonNode acknowledgement = confirmedAcks.get(recordId);
            boolean hasUnknown = unknownOutcomes.contains(recordId);
            boolean hasFailure = failedOutcomes.contains(recordId);
            boolean hasAck = acknowledgement != null;
            boolean ambiguous = outcomeCounts.getOrDefault(recordId, 0) > 1
                    || (hasAck && hasUnknown)
                    || (hasAck && hasFailure)
                    || (hasUnknown && hasFailure);

            ObjectNode outcome = outcomes.addObject();
            outcome.put("recordId", recordId);
            outcome.put("payloadSha256", intent.getValue());

            if (ambiguous) {
                outcome.put("outcome", "UNKNOWN");
            } else if (hasAck) {
                outcome.put("outcome", "ACKNOWLEDGED");
                outcome.put("topic", acknowledgement.path("topic").asText());
                outcome.put("partition", acknowledgement.path("partition").asInt());
                outcome.put("offset", acknowledgement.path("offset").asLong());
            } else if (hasUnknown) {
                outcome.put("outcome", "UNKNOWN");
            } else if (hasFailure) {
                outcome.put("outcome", "NOT_ACKNOWLEDGED");
            } else {
                outcome.put("outcome", "UNKNOWN");
            }
        }

        ObjectNode readbackSource = bundle.putObject("postRecoveryReadback");
        readbackSource.put("sourceId", "post-recovery-readback:" + runId + ":" + UUID.randomUUID());
        readbackSource.put("complete", scanComplete);
        ArrayNode observed = readbackSource.putArray("records");
        for (Map.Entry<String, List<ObservedRecord>> entry
                : new java.util.TreeMap<>(observedById).entrySet()) {
            List<ObservedRecord> records = entry.getValue().stream()
                    .sorted(java.util.Comparator.comparing(ObservedRecord::topic)
                            .thenComparingInt(ObservedRecord::partition)
                            .thenComparingLong(ObservedRecord::offset))
                    .toList();
            for (ObservedRecord record : records) {
                ObjectNode item = observed.addObject();
                item.put("recordId", record.recordId());
                item.put("payloadSha256", record.payloadSha256());
                item.put("topic", record.topic());
                item.put("partition", record.partition());
                item.put("offset", record.offset());
            }
        }
        return bundle;
    }

    private Map<String, List<ObservedRecord>> scanTopic(RunStore.Run run, long timeoutMs) throws Exception {
        Properties adminProperties = new Properties();
        adminProperties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, run.bootstrapServers());

        List<TopicPartition> partitions = new ArrayList<>();
        try (AdminClient admin = AdminClient.create(adminProperties)) {
            Map<String, TopicDescription> descriptions = admin.describeTopics(List.of(run.topic()))
                    .allTopicNames().get(timeoutMs, TimeUnit.MILLISECONDS);
            TopicDescription description = descriptions.get(run.topic());
            if (description == null || description.partitions().isEmpty()) {
                throw new IOException("Topic does not exist or has no partitions: " + run.topic());
            }
            description.partitions().forEach(info ->
                    partitions.add(new TopicPartition(run.topic(), info.partition())));
        }

        Properties consumerProperties = new Properties();
        consumerProperties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, run.bootstrapServers());
        consumerProperties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProperties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProperties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        consumerProperties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProperties.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_uncommitted");
        consumerProperties.put(ConsumerConfig.CLIENT_ID_CONFIG, "recoveryguard-lab-verifier-" + run.runId());
        consumerProperties.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, "30000");
        consumerProperties.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "30000");

        Map<String, List<ObservedRecord>> recordsById = new HashMap<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProperties)) {
            consumer.assign(partitions);
            Map<TopicPartition, Long> endOffsets = consumer.endOffsets(partitions, Duration.ofSeconds(30));
            consumer.seekToBeginning(partitions);

            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
            boolean complete = false;
            while (System.nanoTime() < deadline) {
                long remainingNanos = deadline - System.nanoTime();
                if (remainingNanos <= 0) {
                    break;
                }
                Duration pollTimeout = Duration.ofNanos(Math.min(
                        POLL_INTERVAL.toNanos(), remainingNanos));
                ConsumerRecords<String, String> records = consumer.poll(pollTimeout);

                for (ConsumerRecord<String, String> record : records) {
                    if (!isBeforeCapturedEndOffset(record, endOffsets) || record.key() == null) {
                        continue;
                    }

                    String payloadHash = record.value() == null
                            ? Hashing.sha256(new byte[0])
                            : Hashing.sha256(record.value().getBytes(StandardCharsets.UTF_8));
                    recordsById.computeIfAbsent(record.key(), ignored -> new ArrayList<>())
                            .add(new ObservedRecord(
                                    record.key(), record.topic(), record.partition(), record.offset(), payloadHash));
                }

                complete = true;
                for (TopicPartition partition : partitions) {
                    remainingNanos = deadline - System.nanoTime();
                    if (remainingNanos <= 0) {
                        complete = false;
                        break;
                    }
                    long position;
                    try {
                        position = consumer.position(partition, Duration.ofNanos(remainingNanos));
                    } catch (TimeoutException timeoutException) {
                        return null;
                    }
                    if (position < endOffsets.getOrDefault(partition, 0L)) {
                        complete = false;
                        break;
                    }
                }
                if (complete) {
                    break;
                }
            }
            if (!complete) {
                return null;
            }
        }
        return recordsById;
    }

    static int countContradictoryProducerOutcomes(List<JsonNode> events) {
        Map<String, Integer> outcomeCounts = new HashMap<>();
        for (JsonNode event : events) {
            String type = event.path("eventType").asText();
            if (type.equals("ACK_CONFIRMED")
                    || type.equals("OUTCOME_UNKNOWN")
                    || type.equals("SEND_ERROR")) {
                String recordId = event.path("recordId").asText();
                if (!recordId.isBlank()) {
                    outcomeCounts.merge(recordId, 1, Integer::sum);
                }
            }
        }
        return (int) outcomeCounts.values().stream().filter(count -> count > 1).count();
    }

    static int countReadbackMatchesRejectedOutcome(
            Set<String> failedOutcomes,
            Map<String, List<ObservedRecord>> observedById) {
        return (int) failedOutcomes.stream()
                .filter(recordId -> !observedById.getOrDefault(recordId, List.of()).isEmpty())
                .count();
    }

    static boolean isBeforeCapturedEndOffset(
            ConsumerRecord<String, String> record,
            Map<TopicPartition, Long> endOffsets) {
        TopicPartition partition = new TopicPartition(record.topic(), record.partition());
        return record.offset() < endOffsets.getOrDefault(partition, 0L);
    }

    record VerificationResult(String status, ObjectNode report) {
    }

    record ObservedRecord(
            String recordId, String topic, int partition, long offset, String payloadSha256) {
    }
}
