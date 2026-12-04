package com.recoveryguard.lab.groundtruth;

import org.junit.jupiter.api.Test;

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
}
