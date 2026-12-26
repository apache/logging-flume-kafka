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
package org.apache.flume.shared.kafka.test;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.errors.SslAuthenticationException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.rules.ExternalResource;
import org.junit.rules.TemporaryFolder;

/**
 * An embedded Kafka broker with a TLS listener for each {@link Listener} certificate.
 *
 * <p>The certificates are generated at run time. The tests can check the content of the topics through an additional
 * plain text listener.</p>
 */
public final class KafkaTlsServer extends ExternalResource {

    /**
     * The TLS listeners of the broker, which differ in the certificate they present.
     */
    @SuppressWarnings("PMD.AvoidUsingHardCodedIP")
    public enum Listener {
        // Certificates that match the host name of the listener
        LOCALHOST_CN("localhost", "CN=localhost", null, null),
        LOCALHOST_DNS("localhost", "CN=Test Server", "localhost", null),
        LOCALHOST_IP("127.0.0.1", "CN=Test Server", null, "127.0.0.1"),
        // Certificates for another host
        OTHER_CN("localhost", "CN=other.example.org", null, null),
        OTHER_DNS("localhost", "CN=Other Server", "other.example.org", null),
        OTHER_IP("127.0.0.1", "CN=Other Server", null, "127.0.0.2"),
        // A certificate that matches the host name, but is signed by an unknown CA
        UNKNOWN_CA("localhost", "CN=localhost", "localhost", null);

        private final String host;
        private final String subjectDn;
        private final String dnsName;
        private final String ipAddress;

        Listener(String host, String subjectDn, String dnsName, String ipAddress) {
            this.host = host;
            this.subjectDn = subjectDn;
            this.dnsName = dnsName;
            this.ipAddress = ipAddress;
        }
    }

    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    private final TemporaryFolder folder = new TemporaryFolder();
    private File trustStore;
    private KafkaLocal kafka;

    /**
     * Parameters for the TLS tests: the listener to connect to, whether the client verifies the host name of the
     * broker, and whether the client must accept the connection.
     */
    public static Collection<Object[]> testCases() {
        return Arrays.asList(new Object[][] {
            // Matching certificates are accepted
            {Listener.LOCALHOST_CN, true, true},
            {Listener.LOCALHOST_DNS, true, true},
            {Listener.LOCALHOST_IP, true, true},
            // Certificates for another host are rejected
            {Listener.OTHER_CN, true, false},
            {Listener.OTHER_DNS, true, false},
            {Listener.OTHER_IP, true, false},
            // Unless host name verification is disabled
            {Listener.OTHER_CN, false, true},
            {Listener.OTHER_DNS, false, true},
            {Listener.OTHER_IP, false, true},
            // Certificates from an unknown CA are always rejected
            {Listener.UNKNOWN_CA, true, false},
            {Listener.UNKNOWN_CA, false, false},
        });
    }

    /**
     * Checks if an exception was caused by a failed TLS handshake.
     */
    public static boolean isTlsFailure(Throwable throwable) {
        for (Throwable t = throwable; t != null; t = t.getCause()) {
            if (t instanceof SslAuthenticationException) {
                return true;
            }
        }
        return false;
    }

    @Override
    protected void before() throws Throwable {
        folder.create();
        try {
            kafka = new KafkaLocal(createBrokerProperties());
            kafka.start();
        } catch (Throwable t) {
            after();
            throw t;
        }
    }

    @Override
    protected void after() {
        if (kafka != null) {
            kafka.stop();
            kafka = null;
        }
        folder.delete();
    }

    private Properties createBrokerProperties() throws Exception {
        KeyPair caKeyPair = X509Certificates.generateKeyPair();
        X509Certificate caCertificate = X509Certificates.generateCACertificate(caKeyPair);
        trustStore = folder.newFile("truststore.p12");
        X509Certificates.writeTrustStore(trustStore, caCertificate);
        KeyPair unknownCaKeyPair = X509Certificates.generateKeyPair();
        KeyPair serverKeyPair = X509Certificates.generateKeyPair();

        Properties properties = new Properties();
        StringBuilder listeners = new StringBuilder(KafkaLocal.LISTENERS);
        StringBuilder protocols = new StringBuilder(KafkaLocal.SECURITY_PROTOCOL_MAP);
        for (Listener listener : Listener.values()) {
            KeyPair issuer = listener == Listener.UNKNOWN_CA ? unknownCaKeyPair : caKeyPair;
            X509Certificate certificate = X509Certificates.generateServerCertificate(
                    serverKeyPair, issuer.getPrivate(), listener.subjectDn, listener.dnsName, listener.ipAddress);
            File keyStore = folder.newFile(listener + ".p12");
            X509Certificates.writeKeyStore(keyStore, serverKeyPair, certificate);

            listeners
                    .append(',')
                    .append(listener)
                    .append("://")
                    .append(listener.host)
                    .append(":0");
            protocols.append(',').append(listener).append(":SSL");
            String prefix = "listener.name." + listener.name().toLowerCase(Locale.ROOT) + ".";
            properties.put(prefix + SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG, keyStore.getAbsolutePath());
            properties.put(prefix + SslConfigs.SSL_KEYSTORE_TYPE_CONFIG, X509Certificates.STORE_TYPE);
            properties.put(prefix + SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG, X509Certificates.STORE_PASSWORD);
            properties.put(prefix + SslConfigs.SSL_KEY_PASSWORD_CONFIG, X509Certificates.STORE_PASSWORD);
        }
        properties.put("listeners", listeners.toString());
        properties.put("listener.security.protocol.map", protocols.toString());
        return properties;
    }

    public String getBootstrapServers(Listener listener) {
        return listener.host + ":" + kafka.getBoundPort(listener.name());
    }

    /**
     * The properties that a Kafka client needs to connect to the TLS listeners.
     */
    public Map<String, String> getClientProperties() {
        Map<String, String> properties = new HashMap<>();
        properties.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SSL");
        properties.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, trustStore.getAbsolutePath());
        properties.put(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, X509Certificates.STORE_TYPE);
        properties.put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, X509Certificates.STORE_PASSWORD);
        return properties;
    }

    /**
     * Creates a topic with a single partition.
     */
    public void createTopic(String topic) throws Exception {
        try (AdminClient client = AdminClient.create(getPlainTextProperties())) {
            client.createTopics(Collections.singletonList(new NewTopic(topic, 1, (short) 1)))
                    .all()
                    .get();
        }
    }

    /**
     * Sends a message through the plain text listener.
     */
    public void send(String topic, String message) throws Exception {
        try (KafkaProducer<byte[], byte[]> producer =
                new KafkaProducer<>(getPlainTextProperties(), new ByteArraySerializer(), new ByteArraySerializer())) {
            producer.send(new ProducerRecord<>(topic, message.getBytes(StandardCharsets.UTF_8)))
                    .get();
        }
    }

    /**
     * Reads the messages of a topic through the plain text listener, waiting until there is at least one.
     */
    public List<String> receive(String topic) {
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(
                getPlainTextProperties(), new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            List<TopicPartition> partitions = Collections.singletonList(new TopicPartition(topic, 0));
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            List<String> messages = new ArrayList<>();
            for (ConsumerRecord<byte[], byte[]> message : consumer.poll(TIMEOUT)) {
                messages.add(new String(message.value(), StandardCharsets.UTF_8));
            }
            return messages;
        }
    }

    private Properties getPlainTextProperties() {
        Properties properties = new Properties();
        properties.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        return properties;
    }
}
