/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.flume.source.kafka;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.flume.Context;
import org.apache.flume.channel.ChannelProcessor;
import org.apache.flume.core.test.Whitebox;
import org.apache.flume.event.Event;
import org.apache.flume.instrumentation.kafka.KafkaSourceCounter;
import org.apache.flume.shared.kafka.KafkaSSLUtil;
import org.apache.flume.shared.kafka.test.KafkaTlsServer;
import org.apache.flume.shared.kafka.test.SkipOnWindows;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.RuleChain;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameters;

/**
 * Checks that the {@link KafkaSource} verifies the certificate of the Kafka broker.
 */
@RunWith(Parameterized.class)
public class TestKafkaSourceTls {

    private static final KafkaTlsServer SERVER = new KafkaTlsServer();

    @ClassRule
    public static final RuleChain RULES =
            RuleChain.outerRule(new SkipOnWindows()).around(SERVER);

    @Parameters(name = "{0}, verifyHostname={1}")
    public static Collection<Object[]> data() {
        return KafkaTlsServer.testCases();
    }

    private final KafkaTlsServer.Listener listener;
    private final boolean verifyHostname;
    private final boolean connectionSucceeds;
    private final List<String> messages = new ArrayList<>();
    private final List<Throwable> failures = new ArrayList<>();

    public TestKafkaSourceTls(KafkaTlsServer.Listener listener, boolean verifyHostname, boolean connectionSucceeds) {
        this.listener = listener;
        this.verifyHostname = verifyHostname;
        this.connectionSucceeds = connectionSucceeds;
    }

    @Test
    public void testServerIdentity() throws Exception {
        String topic = UUID.randomUUID().toString();
        String message = "Test message for " + listener;
        SERVER.createTopic(topic);
        SERVER.send(topic, message);

        Context context = new Context();
        context.put(KafkaSourceConstants.BOOTSTRAP_SERVERS, SERVER.getBootstrapServers(listener));
        context.put(KafkaSourceConstants.TOPICS, topic);
        context.put(KafkaSourceConstants.KAFKA_CONSUMER_PREFIX + "group.id", topic);
        context.put(KafkaSourceConstants.KAFKA_CONSUMER_PREFIX + "auto.offset.reset", "earliest");
        SERVER.getClientProperties()
                .forEach((key, value) -> context.put(KafkaSourceConstants.KAFKA_CONSUMER_PREFIX + key, value));
        if (!verifyHostname) {
            context.put(KafkaSourceConstants.KAFKA_CONSUMER_PREFIX + KafkaSSLUtil.SSL_DISABLE_FQDN_CHECK, "true");
        }

        KafkaSource source = new KafkaSource();
        source.configure(context);
        source.setChannelProcessor(createChannelProcessor());
        // The source does not throw exceptions, but reports them to its counter
        Whitebox.setInternalState(source, "counter", createCounter());
        source.start();
        try {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (messages.isEmpty() && failures.isEmpty() && System.nanoTime() < deadline) {
                source.process();
            }
        } finally {
            source.stop();
        }

        if (connectionSucceeds) {
            assertEquals(Collections.emptyList(), failures);
            assertEquals(Collections.singletonList(message), messages);
        } else {
            assertEquals(Collections.emptyList(), messages);
            assertEquals(1, failures.size());
            assertTrue("Not a TLS failure: " + failures, KafkaTlsServer.isTlsFailure(failures.get(0)));
        }
    }

    private ChannelProcessor createChannelProcessor() {
        ChannelProcessor processor = mock(ChannelProcessor.class);
        doAnswer(invocation -> {
                    List<Event> events = invocation.getArgument(0);
                    events.forEach(event -> messages.add(new String(event.getBody(), StandardCharsets.UTF_8)));
                    return null;
                })
                .when(processor)
                .processEventBatch(anyList());
        return processor;
    }

    private KafkaSourceCounter createCounter() {
        KafkaSourceCounter counter = mock(KafkaSourceCounter.class);
        doAnswer(invocation -> {
                    failures.add(invocation.getArgument(0));
                    return 0L;
                })
                .when(counter)
                .incrementEventReadOrChannelFail(any());
        return counter;
    }
}
