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
import java.io.FileOutputStream;
import java.io.OutputStream;
import java.math.BigInteger;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import org.bouncycastle.asn1.x500.X500Name;
import org.bouncycastle.asn1.x509.BasicConstraints;
import org.bouncycastle.asn1.x509.ExtendedKeyUsage;
import org.bouncycastle.asn1.x509.Extension;
import org.bouncycastle.asn1.x509.GeneralName;
import org.bouncycastle.asn1.x509.GeneralNames;
import org.bouncycastle.asn1.x509.KeyPurposeId;
import org.bouncycastle.asn1.x509.KeyUsage;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.operator.ContentSigner;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;

/**
 * Generates X.509 certificates and key stores for TLS tests.
 */
final class X509Certificates {

    static final String STORE_TYPE = "PKCS12";
    static final String STORE_PASSWORD = "aStoreSecret";

    private static final String CA_DN = "CN=Test CA";
    private static final long MINUTE_IN_MILLIS = 60_000L;
    private static final long DAY_IN_MILLIS = 24 * 60 * MINUTE_IN_MILLIS;
    private static final SecureRandom RANDOM = new SecureRandom();

    static KeyPair generateKeyPair() throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        return generator.generateKeyPair();
    }

    static X509Certificate generateCACertificate(KeyPair keyPair) throws Exception {
        JcaX509v3CertificateBuilder builder = getCertificateBuilder(keyPair.getPublic(), CA_DN, true);
        builder.addExtension(Extension.keyUsage, true, new KeyUsage(KeyUsage.keyCertSign));
        return buildCertificate(builder, keyPair.getPrivate());
    }

    /**
     * Creates a server certificate signed by the test CA.
     *
     * @param keyPair the subject key pair
     * @param caKey the private key of the CA
     * @param subjectDn the subject distinguished name, for example {@code CN=example.com}
     * @param dnsName a DNS Subject Alternative Name, or {@code null} to omit it
     * @param ipAddress an IP address Subject Alternative Name, or {@code null} to omit it
     */
    static X509Certificate generateServerCertificate(
            KeyPair keyPair, PrivateKey caKey, String subjectDn, String dnsName, String ipAddress) throws Exception {
        JcaX509v3CertificateBuilder builder = getCertificateBuilder(keyPair.getPublic(), subjectDn, false);
        builder.addExtension(
                Extension.keyUsage, true, new KeyUsage(KeyUsage.digitalSignature | KeyUsage.keyEncipherment));
        builder.addExtension(Extension.extendedKeyUsage, false, new ExtendedKeyUsage(KeyPurposeId.id_kp_serverAuth));
        List<GeneralName> names = new ArrayList<>();
        if (dnsName != null) {
            names.add(new GeneralName(GeneralName.dNSName, dnsName));
        }
        if (ipAddress != null) {
            names.add(new GeneralName(GeneralName.iPAddress, ipAddress));
        }
        if (!names.isEmpty()) {
            builder.addExtension(
                    Extension.subjectAlternativeName, false, new GeneralNames(names.toArray(new GeneralName[0])));
        }
        return buildCertificate(builder, caKey);
    }

    /**
     * Writes a key store with a single private key entry.
     */
    static void writeKeyStore(File file, KeyPair keyPair, X509Certificate... chain) throws Exception {
        KeyStore keyStore = KeyStore.getInstance(STORE_TYPE);
        keyStore.load(null, null);
        keyStore.setKeyEntry("key", keyPair.getPrivate(), STORE_PASSWORD.toCharArray(), (Certificate[]) chain);
        store(keyStore, file);
    }

    /**
     * Writes a trust store with a single trusted certificate.
     */
    static void writeTrustStore(File file, X509Certificate certificate) throws Exception {
        KeyStore trustStore = KeyStore.getInstance(STORE_TYPE);
        trustStore.load(null, null);
        trustStore.setCertificateEntry("ca", certificate);
        store(trustStore, file);
    }

    private static void store(KeyStore keyStore, File file) throws Exception {
        try (OutputStream out = new FileOutputStream(file)) {
            keyStore.store(out, STORE_PASSWORD.toCharArray());
        }
    }

    private static JcaX509v3CertificateBuilder getCertificateBuilder(
            PublicKey subjectKey, String subjectDn, boolean isCa) throws Exception {
        long now = System.currentTimeMillis();
        JcaX509v3CertificateBuilder builder = new JcaX509v3CertificateBuilder(
                new X500Name(CA_DN),
                new BigInteger(64, RANDOM),
                new Date(now - MINUTE_IN_MILLIS),
                new Date(now + DAY_IN_MILLIS),
                new X500Name(subjectDn),
                subjectKey);
        builder.addExtension(Extension.basicConstraints, true, new BasicConstraints(isCa));
        return builder;
    }

    private static X509Certificate buildCertificate(JcaX509v3CertificateBuilder builder, PrivateKey signerKey)
            throws Exception {
        ContentSigner signer = new JcaContentSignerBuilder("SHA256withRSA").build(signerKey);
        return new JcaX509CertificateConverter().getCertificate(builder.build(signer));
    }

    private X509Certificates() {}
}
