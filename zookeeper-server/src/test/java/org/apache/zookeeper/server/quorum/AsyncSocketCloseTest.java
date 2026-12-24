/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.zookeeper.server.quorum;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.mockito.Mockito.mock;
import java.io.IOException;
import java.net.Socket;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

public class AsyncSocketCloseTest {

    private final CompletableFuture<Thread> closing = new CompletableFuture<>();
    private final CompletableFuture<Void> allowClose = new CompletableFuture<>();
    private final Socket socket = new Socket() {
        @Override
        public synchronized void close() throws IOException {
            closing.complete(Thread.currentThread());
            allowClose.join();
            super.close();
        }

        // Socket.isClosed() can wait for the same lock as close().
        @Override
        public synchronized boolean isClosed() {
            return super.isClosed();
        }
    };

    @BeforeClass
    public static void enableAsyncClose() throws Exception {
        Properties config = new Properties();
        config.setProperty("dataDir", System.getProperty("build.test.dir", "target"));
        config.setProperty("leader.closeSocketAsync", "true");
        config.setProperty("learner.closeSocketAsync", "true");
        new QuorumPeerConfig().parseProperties(config);
    }

    @AfterClass
    public static void clearProperties() {
        System.clearProperty("zookeeper.leader.closeSocketAsync");
        System.clearProperty("zookeeper.learner.closeSocketAsync");
    }

    @After
    public void releaseClose() {
        allowClose.complete(null);
    }

    @Test
    public void testLeaderDoesNotWaitForStalledLearner() throws Exception {
        LearnerHandler handler = new LearnerHandler(socket, null, mock(LearnerMaster.class));
        assertNonBlockingShutdown(handler::shutdown);
    }

    @Test
    public void testLearnerDoesNotWaitForStalledLeader() throws Exception {
        Learner learner = new Learner();
        learner.self = new QuorumPeer();
        learner.zk = mock(LearnerZooKeeperServer.class);
        learner.sock = socket;
        Thread closer = assertNonBlockingShutdown(learner::shutdown);
        try (Socket replacement = new Socket()) {
            learner.sock = replacement;
            releaseClose();
            closer.join(SECONDS.toMillis(5));
            assertFalse("Socket close did not finish", closer.isAlive());
            assertSame("A late close cleared the new connection", replacement, learner.getSocket());
        }
    }

    private Thread assertNonBlockingShutdown(Runnable shutdown) throws Exception {
        CompletableFuture<Void> first = CompletableFuture.runAsync(shutdown);
        Thread closer = closing.get(5, SECONDS);
        first.get(5, SECONDS);
        // The heartbeat and I/O threads can shut down the same connection.
        CompletableFuture.runAsync(shutdown).get(5, SECONDS);
        return closer;
    }

}
