package com.recoveryguard.lab.groundtruth;

import java.io.IOException;

interface ToxicRemover {
    void removeToxic(String proxyName, String toxicName) throws IOException, InterruptedException;
}
