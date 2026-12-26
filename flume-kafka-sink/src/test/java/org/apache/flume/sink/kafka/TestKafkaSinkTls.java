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
package org.apache.flume.sink.kafka;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.Collections;
import java.util.UUID;
import org.apache.flume.Channel;
import org.apache.flume.Context;
import org.apache.flume.EventDeliveryException;
import org.apache.flume.Sink;
import org.apache.flume.Transaction;
import org.apache.flume.channel.MemoryChannel;
import org.apache.flume.conf.Configurables;
import org.apache.flume.event.EventBuilder;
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
 * Checks that the {@link KafkaSink} verifies the certificate of the Kafka broker.
 */
@RunWith(Parameterized.class)
public class TestKafkaSinkTls {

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

    public TestKafkaSinkTls(KafkaTlsServer.Listener listener, boolean verifyHostname, boolean connectionSucceeds) {
        this.listener = listener;
        this.verifyHostname = verifyHostname;
        this.connectionSucceeds = connectionSucceeds;
    }

    @Test
    public void testServerIdentity() throws Exception {
        String topic = UUID.randomUUID().toString();
        SERVER.createTopic(topic);

        Context context = new Context();
        context.put(KafkaSinkConstants.BOOTSTRAP_SERVERS_CONFIG, SERVER.getBootstrapServers(listener));
        context.put(KafkaSinkConstants.TOPIC_CONFIG, topic);
        SERVER.getClientProperties()
                .forEach((key, value) -> context.put(KafkaSinkConstants.KAFKA_PRODUCER_PREFIX + key, value));
        if (!verifyHostname) {
            context.put(KafkaSinkConstants.KAFKA_PRODUCER_PREFIX + KafkaSSLUtil.SSL_DISABLE_FQDN_CHECK, "true");
        }

        Channel channel = new MemoryChannel();
        Configurables.configure(channel, new Context());
        KafkaSink sink = new KafkaSink();
        Configurables.configure(sink, context);
        sink.setChannel(channel);
        sink.start();
        try {
            String message = "Test message for " + listener;
            Transaction transaction = channel.getTransaction();
            transaction.begin();
            channel.put(EventBuilder.withBody(message, StandardCharsets.UTF_8));
            transaction.commit();
            transaction.close();

            if (connectionSucceeds) {
                assertEquals(Sink.Status.READY, sink.process());
                assertEquals(Collections.singletonList(message), SERVER.receive(topic));
            } else {
                EventDeliveryException exception = assertThrows(EventDeliveryException.class, sink::process);
                assertTrue("Not a TLS failure: " + exception.getCause(), KafkaTlsServer.isTlsFailure(exception));
            }
        } finally {
            sink.stop();
        }
    }
}
