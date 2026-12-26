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
package org.apache.flume.channel.kafka;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.Collections;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.flume.Context;
import org.apache.flume.Transaction;
import org.apache.flume.conf.Configurables;
import org.apache.flume.event.Event;
import org.apache.flume.event.EventBuilder;
import org.apache.flume.exception.ChannelException;
import org.apache.flume.shared.kafka.KafkaSSLUtil;
import org.apache.flume.shared.kafka.test.KafkaTlsServer;
import org.apache.flume.shared.kafka.test.SkipOnWindows;
import org.junit.After;
import org.junit.Before;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.RuleChain;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameters;

/**
 * Checks that the producer and the consumer of {@link KafkaChannel} verify the certificate of the Kafka broker.
 */
@RunWith(Parameterized.class)
public class TestKafkaChannelTls {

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

    private String topic;
    private KafkaChannel channel;

    public TestKafkaChannelTls(KafkaTlsServer.Listener listener, boolean verifyHostname, boolean connectionSucceeds) {
        this.listener = listener;
        this.verifyHostname = verifyHostname;
        this.connectionSucceeds = connectionSucceeds;
    }

    @Before
    public void setUp() throws Exception {
        topic = UUID.randomUUID().toString();
        SERVER.createTopic(topic);

        Context context = new Context();
        context.put(KafkaChannelConfiguration.BOOTSTRAP_SERVERS_CONFIG, SERVER.getBootstrapServers(listener));
        context.put(KafkaChannelConfiguration.TOPIC_CONFIG, topic);
        context.put(KafkaChannelConfiguration.KAFKA_CONSUMER_PREFIX + "group.id", topic);
        context.put(KafkaChannelConfiguration.PARSE_AS_FLUME_EVENT, "false");
        configureTls(context, KafkaChannelConfiguration.KAFKA_PRODUCER_PREFIX);
        configureTls(context, KafkaChannelConfiguration.KAFKA_CONSUMER_PREFIX);
        channel = new KafkaChannel();
        Configurables.configure(channel, context);
        channel.start();
    }

    private void configureTls(Context context, String prefix) {
        SERVER.getClientProperties().forEach((key, value) -> context.put(prefix + key, value));
        if (!verifyHostname) {
            context.put(prefix + KafkaSSLUtil.SSL_DISABLE_FQDN_CHECK, "true");
        }
    }

    @After
    public void tearDown() {
        if (channel != null) {
            channel.stop();
        }
    }

    @Test
    public void testPut() throws Exception {
        String message = "Test message for " + listener;
        Transaction transaction = channel.getTransaction();
        transaction.begin();
        try {
            channel.put(EventBuilder.withBody(message, StandardCharsets.UTF_8));
            if (connectionSucceeds) {
                transaction.commit();
                assertEquals(Collections.singletonList(message), SERVER.receive(topic));
            } else {
                assertTlsFailure(assertThrows(ChannelException.class, transaction::commit));
                transaction.rollback();
            }
        } finally {
            transaction.close();
        }
    }

    @Test
    public void testTake() throws Exception {
        String message = "Test message for " + listener;
        SERVER.send(topic, message);
        Transaction transaction = channel.getTransaction();
        transaction.begin();
        try {
            if (connectionSucceeds) {
                Event event = takeEvent();
                assertNotNull("No event received", event);
                assertEquals(message, new String(event.getBody(), StandardCharsets.UTF_8));
                transaction.commit();
            } else {
                assertTlsFailure(assertThrows(ChannelException.class, this::takeEvent));
                transaction.rollback();
            }
        } finally {
            transaction.close();
        }
    }

    /**
     * Polls the channel until it returns an event, since the consumer needs some time to join its group.
     */
    private Event takeEvent() {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        Event event = null;
        while (event == null && System.nanoTime() < deadline) {
            event = channel.take();
        }
        return event;
    }

    private static void assertTlsFailure(ChannelException exception) {
        assertTrue("Not a TLS failure: " + exception.getCause(), KafkaTlsServer.isTlsFailure(exception));
    }
}
