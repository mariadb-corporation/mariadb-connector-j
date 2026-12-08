// SPDX-License-Identifier: LGPL-2.1-or-later
// Copyright (c) 2012-2014 Monty Program Ab
// Copyright (c) 2015-2026 MariaDB plc
package org.mariadb.jdbc.unit.client;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.InputStream;
import java.net.InetAddress;
import java.net.Socket;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSession;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509ExtendedTrustManager;
import javax.net.ssl.X509TrustManager;
import org.junit.jupiter.api.Test;
import org.mariadb.jdbc.client.tls.MariaDbX509DeferredIdentityTrustManager;

/**
 * Verifies, over real loopback TLS handshakes, that {@link MariaDbX509DeferredIdentityTrustManager}
 * asks for the fingerprint validation of an accepted self-signed certificate (and only when the
 * certificate is not CA-trusted), for a new TLS session as for a resumed one.
 */
class MariaDbX509DeferredIdentityTrustManagerTest {

  private static final char[] PASSWORD = "changeit".toCharArray();

  private static KeyStore serverKeyStore() throws Exception {
    KeyStore ks = KeyStore.getInstance("PKCS12");
    try (InputStream in =
        MariaDbX509DeferredIdentityTrustManagerTest.class.getResourceAsStream(
            "/loopback-server.p12")) {
      assertNotNull(in, "loopback-server.p12 test resource missing");
      ks.load(in, PASSWORD);
    }
    return ks;
  }

  private static byte[] sha256(X509Certificate cert) throws Exception {
    return MessageDigest.getInstance("SHA-256").digest(cert.getEncoded());
  }

  private static X509TrustManager firstX509(TrustManagerFactory tmf) {
    for (TrustManager tm : tmf.getTrustManagers()) {
      if (tm instanceof X509TrustManager manager) return manager;
    }
    throw new IllegalStateException("no X509TrustManager");
  }

  /** System trust managers — do NOT trust the loopback server's self-signed certificate. */
  private static X509TrustManager systemTrustManager() throws Exception {
    TrustManagerFactory tmf =
        TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
    tmf.init((KeyStore) null);
    return firstX509(tmf);
  }

  /** Trust managers that DO trust the given certificate. */
  private static X509TrustManager trustManagerTrusting(X509Certificate cert) throws Exception {
    KeyStore ts = KeyStore.getInstance("PKCS12");
    ts.load(null, null);
    ts.setCertificateEntry("server", cert);
    TrustManagerFactory tmf =
        TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
    tmf.init(ts);
    return firstX509(tmf);
  }

  /**
   * Loopback TLS server with one SSLContext for all its connections, so that a client can resume a
   * TLS session. It answers one byte to the byte each client sends.
   */
  private static final class LoopbackServer implements AutoCloseable {
    private final SSLServerSocket serverSocket;
    private final AtomicReference<Throwable> error = new AtomicReference<>();
    private final Thread thread;

    LoopbackServer() throws Exception {
      KeyManagerFactory kmf =
          KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
      kmf.init(serverKeyStore(), PASSWORD);
      SSLContext serverCtx = SSLContext.getInstance("TLS");
      serverCtx.init(kmf.getKeyManagers(), null, null);
      serverSocket =
          (SSLServerSocket)
              serverCtx
                  .getServerSocketFactory()
                  .createServerSocket(0, 5, InetAddress.getLoopbackAddress());
      thread = new Thread(this::serve, "loopback-tls-server");
      thread.setDaemon(true);
      thread.start();
    }

    private void serve() {
      while (!serverSocket.isClosed()) {
        try (SSLSocket s = (SSLSocket) serverSocket.accept()) {
          s.setSoTimeout(15_000);
          s.startHandshake();
          if (s.getInputStream().read() >= 0) {
            s.getOutputStream().write(1);
            s.getOutputStream().flush();
            s.getInputStream().read(); // until the client closes
          }
        } catch (Throwable t) {
          if (!serverSocket.isClosed()) error.set(t);
        }
      }
    }

    int port() {
      return serverSocket.getLocalPort();
    }

    @Override
    public void close() throws Exception {
      serverSocket.close();
      thread.join(15_000);
    }
  }

  private static SSLContext clientContext(TrustManager trustManager) throws Exception {
    SSLContext clientCtx = SSLContext.getInstance("TLS");
    clientCtx.init(null, new TrustManager[] {trustManager}, null);
    return clientCtx;
  }

  /**
   * One connection to the loopback server, as the driver does it: handshake, then the TLS session
   * is what tells if a fingerprint remains to be validated.
   *
   * @param peerHost when not null, JSSE endpoint identification (hostname verification) is enabled
   *     for this host, as sslMode=verify-full does
   * @param protocol TLS protocol to use, null for the JSSE default
   * @return TLS session of the connection
   */
  private static SSLSession connect(
      LoopbackServer server, SSLContext clientCtx, String peerHost, String protocol)
      throws Exception {
    try (SSLSocket client =
        (SSLSocket)
            clientCtx
                .getSocketFactory()
                .createSocket(
                    new Socket(InetAddress.getLoopbackAddress(), server.port()),
                    peerHost == null ? "localhost" : peerHost,
                    server.port(),
                    true)) {
      client.setSoTimeout(15_000);
      if (protocol != null) client.setEnabledProtocols(new String[] {protocol});
      if (peerHost != null) {
        SSLParameters params = client.getSSLParameters();
        params.setEndpointIdentificationAlgorithm("HTTPS");
        client.setSSLParameters(params);
      }
      client.startHandshake();
      SSLSession session = client.getSession();
      // reading the answer is what makes JSSE take the session tickets of TLS 1.3
      client.getOutputStream().write(1);
      client.getOutputStream().flush();
      assertEquals(1, client.getInputStream().read());
      if (server.error.get() != null) {
        throw new AssertionError("server side failed", server.error.get());
      }
      return session;
    }
  }

  private static byte[] connectAndGetFingerprintToValidate(
      MariaDbX509DeferredIdentityTrustManager clientTm, String peerHost) throws Exception {
    try (LoopbackServer server = new LoopbackServer()) {
      return clientTm.fingerprintToValidate(
          connect(server, clientContext(clientTm), peerHost, null));
    }
  }

  /** Counts the certificate validations JSSE asks during handshakes. */
  private static final class CountingTrustManager extends X509ExtendedTrustManager {
    private final X509ExtendedTrustManager delegate;
    private final AtomicInteger handshakeChecks = new AtomicInteger();

    CountingTrustManager(X509TrustManager delegate) {
      this.delegate = (X509ExtendedTrustManager) delegate;
    }

    @Override
    public void checkServerTrusted(X509Certificate[] chain, String authType, Socket socket)
        throws CertificateException {
      handshakeChecks.incrementAndGet();
      delegate.checkServerTrusted(chain, authType, socket);
    }

    @Override
    public void checkServerTrusted(X509Certificate[] chain, String authType, SSLEngine engine)
        throws CertificateException {
      handshakeChecks.incrementAndGet();
      delegate.checkServerTrusted(chain, authType, engine);
    }

    @Override
    public void checkServerTrusted(X509Certificate[] chain, String authType)
        throws CertificateException {
      delegate.checkServerTrusted(chain, authType);
    }

    @Override
    public void checkClientTrusted(X509Certificate[] chain, String authType, Socket socket)
        throws CertificateException {
      delegate.checkClientTrusted(chain, authType, socket);
    }

    @Override
    public void checkClientTrusted(X509Certificate[] chain, String authType, SSLEngine engine)
        throws CertificateException {
      delegate.checkClientTrusted(chain, authType, engine);
    }

    @Override
    public void checkClientTrusted(X509Certificate[] chain, String authType)
        throws CertificateException {
      delegate.checkClientTrusted(chain, authType);
    }

    @Override
    public X509Certificate[] getAcceptedIssuers() {
      return delegate.getAcceptedIssuers();
    }
  }

  @Test
  void hostnameMismatchRejectedWhenCertificateIsTrusted() throws Exception {
    // chain validates, so the JSSE endpoint identification verdict is final
    X509Certificate serverCert = (X509Certificate) serverKeyStore().getCertificate("test");
    MariaDbX509DeferredIdentityTrustManager tm =
        new MariaDbX509DeferredIdentityTrustManager(trustManagerTrusting(serverCert));
    assertThrows(
        SSLException.class, () -> connectAndGetFingerprintToValidate(tm, "wrong.host.example"));
  }

  @Test
  void hostnameMismatchDeferredForSelfSignedCertificate() throws Exception {
    // chain does not validate: identity is proven by the fingerprint during authentication, so
    // the hostname mismatch does not fail the handshake
    byte[] expected = sha256((X509Certificate) serverKeyStore().getCertificate("test"));
    byte[] fingerprint =
        connectAndGetFingerprintToValidate(
            new MariaDbX509DeferredIdentityTrustManager(systemTrustManager()),
            "wrong.host.example");
    assertArrayEquals(expected, fingerprint);
  }

  @Test
  void fingerprintToValidateForSelfSignedCertificate() throws Exception {
    byte[] expected = sha256((X509Certificate) serverKeyStore().getCertificate("test"));

    byte[] fingerprint =
        connectAndGetFingerprintToValidate(
            new MariaDbX509DeferredIdentityTrustManager(systemTrustManager()), null);

    assertNotNull(fingerprint, "an untrusted self-signed cert must have its fingerprint validated");
    assertArrayEquals(
        expected, fingerprint, "fingerprint must be SHA-256 of the server certificate");
  }

  @Test
  void noFingerprintToValidateWhenCertificateIsTrusted() throws Exception {
    X509Certificate serverCert = (X509Certificate) serverKeyStore().getCertificate("test");

    byte[] fingerprint =
        connectAndGetFingerprintToValidate(
            new MariaDbX509DeferredIdentityTrustManager(trustManagerTrusting(serverCert)), null);

    assertNull(fingerprint, "a CA-trusted certificate has no fingerprint to validate");
  }

  @Test
  void resumedSessionStillAsksFingerprintValidationTls13() throws Exception {
    resumedSessionStillAsksFingerprintValidation("TLSv1.3");
  }

  @Test
  void resumedSessionStillAsksFingerprintValidationTls12() throws Exception {
    resumedSessionStillAsksFingerprintValidation("TLSv1.2");
  }

  /**
   * JSSE does not call the trust manager when it resumes a TLS session: the fingerprint to validate
   * must then come from the session, or a connection on a resumed session would skip the validation
   * of an untrusted certificate.
   */
  private static void resumedSessionStillAsksFingerprintValidation(String protocol)
      throws Exception {
    byte[] expected = sha256((X509Certificate) serverKeyStore().getCertificate("test"));
    CountingTrustManager counting = new CountingTrustManager(systemTrustManager());
    MariaDbX509DeferredIdentityTrustManager tm =
        new MariaDbX509DeferredIdentityTrustManager(counting);
    SSLContext clientCtx = clientContext(tm);

    try (LoopbackServer server = new LoopbackServer()) {
      SSLSession first = connect(server, clientCtx, null, protocol);
      assertEquals(protocol, first.getProtocol());
      assertEquals(1, counting.handshakeChecks.get());
      assertArrayEquals(expected, tm.fingerprintToValidate(first));

      SSLSession second = connect(server, clientCtx, null, protocol);
      assertEquals(
          1,
          counting.handshakeChecks.get(),
          "second connection must resume the session, without certificate validation by JSSE");
      assertArrayEquals(
          expected,
          tm.fingerprintToValidate(second),
          "a resumed session of an untrusted certificate still has a fingerprint to validate");
    }
  }

  @Test
  void resumedSessionOfTrustedCertificateHasNoFingerprintToValidate() throws Exception {
    for (String protocol : new String[] {"TLSv1.3", "TLSv1.2"}) {
      X509Certificate serverCert = (X509Certificate) serverKeyStore().getCertificate("test");
      CountingTrustManager counting = new CountingTrustManager(trustManagerTrusting(serverCert));
      MariaDbX509DeferredIdentityTrustManager tm =
          new MariaDbX509DeferredIdentityTrustManager(counting);
      SSLContext clientCtx = clientContext(tm);

      try (LoopbackServer server = new LoopbackServer()) {
        assertNull(tm.fingerprintToValidate(connect(server, clientCtx, null, protocol)));
        assertNull(tm.fingerprintToValidate(connect(server, clientCtx, null, protocol)));
        assertEquals(1, counting.handshakeChecks.get(), protocol + " session must be resumed");
      }
    }
  }
}
