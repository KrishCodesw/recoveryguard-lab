package com.recoveryguard.lab.groundtruth;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.util.List;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Assumptions;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RecordVerifierTest {
        private static final String RUN_ID = "run-001";
        private static final String CLUSTER_ID = "cluster-001";
        private static final String RECORD_ID = "record-001";
        private static final String PAYLOAD_HASH = "a".repeat(64);
        private static final String LEDGER_HASH = "b".repeat(64);

        @TempDir
        Path temporaryDirectory;

        @Test
        void refusesEvidencePathThatUsesSymlinkIntoRunDirectory() throws Exception {
                Path runDirectory = temporaryDirectory.resolve("run");
                Files.createDirectories(runDirectory);
                Path outsideAlias = temporaryDirectory.resolve("outside-alias");
                try {
                        Files.createSymbolicLink(outsideAlias, runDirectory);
                } catch (UnsupportedOperationException | java.io.IOException e) {
                        Assumptions.assumeTrue(false,
                                        "Symbolic links are not available in this environment: " + e);
                }
                assertThrows(IllegalArgumentException.class,
                                () -> RecordVerifier.resolveEvidenceBundlePath(
                                                outsideAlias.resolve("evidence.json"), runDirectory));
        }

        @Test
        void resolvesEvidencePathOutsideRunDirectory() throws Exception {
                Path runDirectory = temporaryDirectory.resolve("run");
                Files.createDirectories(runDirectory);
                Path requested = temporaryDirectory.resolve("exports/evidence.json");

                Path resolved = RecordVerifier.resolveEvidenceBundlePath(requested, runDirectory);

                Path expected = requested.getParent()
                                .toRealPath()
                                .resolve(requested.getFileName());

                assertEquals(expected, resolved);
                assertTrue(Files.isDirectory(resolved.getParent()));
        }

        @Test
        void includesOnlyRecordsBeforeCapturedEndOffset() {
                Map<TopicPartition, Long> capturedEndOffsets = Map.of(
                                new TopicPartition("test-topic", 0), 10L);

                ConsumerRecord<String, String> lastIncluded = new ConsumerRecord<>("test-topic", 0, 9L, "key-9",
                                "value-9");
                ConsumerRecord<String, String> atEnd = new ConsumerRecord<>("test-topic", 0, 10L, "key-10", "value-10");
                ConsumerRecord<String, String> afterEnd = new ConsumerRecord<>("test-topic", 0, 11L, "key-11",
                                "value-11");

                assertTrue(RecordVerifier.isBeforeCapturedEndOffset(lastIncluded, capturedEndOffsets));
                assertFalse(RecordVerifier.isBeforeCapturedEndOffset(atEnd, capturedEndOffsets));
                assertFalse(RecordVerifier.isBeforeCapturedEndOffset(afterEnd, capturedEndOffsets));
        }

        @Test
        void exportsConfirmedAcknowledgementWithExactLocation() {
                ObjectNode ack = event("ACK_CONFIRMED", RECORD_ID);
                ack.put("topic", "orders");
                ack.put("partition", 2);
                ack.put("offset", 19L);

                ObjectNode bundle = bundle(
                                List.of(ack),
                                Map.of(RECORD_ID, ack),
                                Set.of(),
                                Set.of(),
                                Map.of(RECORD_ID, List.of(observed(RECORD_ID, "orders", 2, 19L))),
                                true);

                JsonNode outcome = outcome(bundle, RECORD_ID);
                assertEquals("ACKNOWLEDGED", outcome.path("outcome").asText());
                assertEquals("orders", outcome.path("topic").asText());
                assertEquals(2, outcome.path("partition").asInt());
                assertEquals(19L, outcome.path("offset").asLong());
                assertTrue(bundle.path("postRecoveryReadback").path("complete").asBoolean());
        }

        @Test
        void exportsUnknownProducerOutcomeAsUnknown() {
                ObjectNode unknown = event("OUTCOME_UNKNOWN", RECORD_ID);

                ObjectNode bundle = bundle(
                                List.of(unknown),
                                Map.of(),
                                Set.of(RECORD_ID),
                                Set.of(),
                                Map.of(),
                                true);

                assertEquals("UNKNOWN", outcome(bundle, RECORD_ID).path("outcome").asText());
        }

        @Test
        void exportsSendErrorWithoutAcknowledgementAsNotAcknowledged() {
                ObjectNode failed = event("SEND_ERROR", RECORD_ID);

                ObjectNode bundle = bundle(
                                List.of(failed),
                                Map.of(),
                                Set.of(),
                                Set.of(RECORD_ID),
                                Map.of(),
                                true);

                assertEquals("NOT_ACKNOWLEDGED", outcome(bundle, RECORD_ID).path("outcome").asText());
        }

        @Test
        void exportsConflictingProducerOutcomesAsUnknown() {
                ObjectNode ack = event("ACK_CONFIRMED", RECORD_ID);
                ack.put("topic", "orders");
                ack.put("partition", 0);
                ack.put("offset", 7L);
                ObjectNode unknown = event("OUTCOME_UNKNOWN", RECORD_ID);

                ObjectNode bundle = bundle(
                                List.of(ack, unknown),
                                Map.of(RECORD_ID, ack),
                                Set.of(RECORD_ID),
                                Set.of(),
                                Map.of(),
                                true);

                assertEquals("UNKNOWN", outcome(bundle, RECORD_ID).path("outcome").asText());
        }

        @Test
        void countsAnyRepeatedOrConflictingProducerOutcomeAsUncertain() {
                ObjectNode ack = event("ACK_CONFIRMED", RECORD_ID);
                ObjectNode unknown = event("OUTCOME_UNKNOWN", RECORD_ID);
                ObjectNode failure = event("SEND_ERROR", RECORD_ID);

                assertEquals(1, RecordVerifier.countContradictoryProducerOutcomes(
                                List.of(ack, failure)));
                assertEquals(1, RecordVerifier.countContradictoryProducerOutcomes(
                                List.of(unknown, failure)));
                assertEquals(1, RecordVerifier.countContradictoryProducerOutcomes(
                                List.of(ack, ack.deepCopy())));
                assertEquals(0, RecordVerifier.countContradictoryProducerOutcomes(
                                List.of(ack)));
        }

        @Test
        void readbackOfRejectedSendIsCountedAsContradiction() {
                Map<String, List<RecordVerifier.ObservedRecord>> observed = Map.of(
                                RECORD_ID, List.of(observed(RECORD_ID, "orders", 0, 7L)));

                assertEquals(1, RecordVerifier.countReadbackMatchesRejectedOutcome(
                                Set.of(RECORD_ID), observed));
                assertEquals(0, RecordVerifier.countReadbackMatchesRejectedOutcome(
                                Set.of("other-record"), observed));
        }

        @Test
        void marksReadbackIncompleteWhenKafkaScanDoesNotComplete() {
                ObjectNode ack = event("ACK_CONFIRMED", RECORD_ID);
                ack.put("topic", "orders");
                ack.put("partition", 0);
                ack.put("offset", 7L);

                ObjectNode bundle = bundle(
                                List.of(ack),
                                Map.of(RECORD_ID, ack),
                                Set.of(),
                                Set.of(),
                                Map.of(),
                                false);

                assertFalse(bundle.path("postRecoveryReadback").path("complete").asBoolean());
                assertEquals(0, bundle.path("postRecoveryReadback").path("records").size());
        }

        @Test
        void exportsReadbackRecordIdentityPayloadAndLocation() {
                ObjectNode bundle = bundle(
                                List.of(),
                                Map.of(),
                                Set.of(),
                                Set.of(),
                                Map.of(RECORD_ID, List.of(observed(RECORD_ID, "orders", 1, 42L))),
                                true);

                JsonNode record = bundle.path("postRecoveryReadback").path("records").get(0);
                assertEquals(RECORD_ID, record.path("recordId").asText());
                assertEquals(PAYLOAD_HASH, record.path("payloadSha256").asText());
                assertEquals("orders", record.path("topic").asText());
                assertEquals(1, record.path("partition").asInt());
                assertEquals(42L, record.path("offset").asLong());
        }

        @Test
        void doesNotTreatMissingProducerResultAsFailedSend() {
                ObjectNode bundle = bundle(
                                List.of(),
                                Map.of(),
                                Set.of(),
                                Set.of(),
                                Map.of(),
                                true);

                assertEquals("UNKNOWN", outcome(bundle, RECORD_ID).path("outcome").asText());
        }

        @Test
        void exportsDistinctSourcesAndLedgerHash() {
                ObjectNode bundle = bundle(
                                List.of(),
                                Map.of(),
                                Set.of(),
                                Set.of(),
                                Map.of(),
                                true);

                String producerSource = bundle.path("producerAcknowledgements").path("sourceId").asText();
                String readbackSource = bundle.path("postRecoveryReadback").path("sourceId").asText();
                assertTrue(producerSource.endsWith(LEDGER_HASH));
                assertFalse(producerSource.equals(readbackSource));
                assertEquals(CLUSTER_ID, bundle.path("clusterId").asText());
                assertEquals(RUN_ID, bundle.path("runId").asText());
        }

        private static ObjectNode bundle(
                        List<JsonNode> events,
                        Map<String, JsonNode> confirmedAcks,
                        Set<String> unknownOutcomes,
                        Set<String> failedOutcomes,
                        Map<String, List<RecordVerifier.ObservedRecord>> observed,
                        boolean scanComplete) {
                return RecordVerifier.createEvidenceBundle(
                                RUN_ID,
                                CLUSTER_ID,
                                LEDGER_HASH,
                                events,
                                Map.of(RECORD_ID, PAYLOAD_HASH),
                                confirmedAcks,
                                unknownOutcomes,
                                failedOutcomes,
                                observed,
                                scanComplete);
        }

        private static ObjectNode event(String type, String recordId) {
                ObjectNode event = JsonSupport.MAPPER.createObjectNode();
                event.put("eventType", type);
                event.put("recordId", recordId);
                return event;
        }

        private static RecordVerifier.ObservedRecord observed(
                        String recordId, String topic, int partition, long offset) {
                return new RecordVerifier.ObservedRecord(
                                recordId, topic, partition, offset, PAYLOAD_HASH);
        }

        private static JsonNode outcome(ObjectNode bundle, String recordId) {
                for (JsonNode outcome : bundle.path("producerAcknowledgements").path("outcomes")) {
                        if (outcome.path("recordId").asText().equals(recordId)) {
                                return outcome;
                        }
                }
                throw new AssertionError("Missing producer outcome for " + recordId);
        }
}
