// SPDX-License-Identifier: LGPL-2.1-or-later
// Copyright (c) 2012-2014 Monty Program Ab
// Copyright (c) 2015-2026 MariaDB plc
package org.mariadb.jdbc.unit.client;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import javax.net.ssl.KeyManager;
import javax.net.ssl.TrustManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mariadb.jdbc.Configuration;
import org.mariadb.jdbc.HostAddress;
import org.mariadb.jdbc.client.tls.MariaDbX509TrustingManager;
import org.mariadb.jdbc.client.tls.TlsContext;
import org.mariadb.jdbc.export.ExceptionFactory;

/**
 * The TLS context (SSLContext) of connections is held by their {@link Configuration}: connections
 * created from the same Configuration object share it, which is what makes JSSE resume their TLS
 * sessions.
 */
class TlsContextTest {

  // Self-signed CA certificate, used to exercise the file-based serverSslCert trust path.
  private static final String PEM =
      "-----BEGIN CERTIFICATE-----\n"
          + "MIIDETCCAfmgAwIBAgIUFsbMgg3jv7RnEEXL2foIbYBjWU8wDQYJKoZIhvcNAQEL\n"
          + "BQAwGDEWMBQGA1UEAwwNbWFyaWFkYi1iZW5jaDAeFw0yNjA2MDIxMzE3NDlaFw0y\n"
          + "NzA2MDIxMzE3NDlaMBgxFjAUBgNVBAMMDW1hcmlhZGItYmVuY2gwggEiMA0GCSqG\n"
          + "SIb3DQEBAQUAA4IBDwAwggEKAoIBAQCPmKaBPjmJrM03E/vzdZrCjy5oPV/vbHNk\n"
          + "33btSv3qu/6dRdiPF2Wo9nbF/cieV7ErbIobJCq+eqnZ18Pj6zCdKROqQxIHbwLe\n"
          + "dJoGja5PLT4gXTLYoiXNvly+swR2139XHfC9xhXdmuN3SwHa2iBeEmjjYsjP9sr5\n"
          + "DbqVaarNugFcayxMXlqsyJ5CoQINcv9/IwZC2+BWx383YbWCiVTle5vNzcZsH9wL\n"
          + "qIcNVs+Q1fS1Aa5N2c6jcQ8/OeEctkcNyoCIovOvCNHfzJPxYHBkt8AjnvTL8MAZ\n"
          + "V2L4OLWnwqXMVhfORRDI+93Ka/wATWCQ1nRCVYN19StkYXVV25xjAgMBAAGjUzBR\n"
          + "MB0GA1UdDgQWBBTsNHsTPQEa3uDaExoi1kxx+ce/6jAfBgNVHSMEGDAWgBTsNHsT\n"
          + "PQEa3uDaExoi1kxx+ce/6jAPBgNVHRMBAf8EBTADAQH/MA0GCSqGSIb3DQEBCwUA\n"
          + "A4IBAQBbtxszP6CCNpFFp6Gc51mJR08telWmd3QrqZVYzuLo2ahsDqxgBnhuK6Hs\n"
          + "lpXMGJnASUVdobpcfzOrxVNt4gxWFtwOrcoD+wi+T5hXBK2ZhisNLTJoB0o0SlUK\n"
          + "BS24NJj2QSGLqXoRQ6iIZNNRp4wxgkC0ymvZyZyTw8eL//fQN2by9GkTQ6krCF7X\n"
          + "ow2tSpMayJvGidnW1cow5JKdUjaf+lHaelJZVAyugweSCsZKAOIiTpyV5ETAlr5y\n"
          + "tU9Wr7rd0xm9Us+oSlxgjGqYQj3CKG2D1FxJu+77MTi7fZGjMdHGEFsi7FqkVq8a\n"
          + "QQAlP37ieG6K7fuMN++XIAJXlwLf\n"
          + "-----END CERTIFICATE-----\n";

  private static TlsContext tlsContext(Configuration conf, HostAddress hostAddress)
      throws SQLException {
    return conf.tlsContext(hostAddress, new ExceptionFactory(conf, hostAddress));
  }

  private static TlsContext tlsContext(Configuration conf) throws SQLException {
    return tlsContext(conf, conf.addresses().get(0));
  }

  @Test
  void connectionsOfAConfigurationShareTheirContext() throws SQLException {
    for (String sslMode : new String[] {"verify-full", "verify-ca", "trust"}) {
      Configuration conf =
          Configuration.parse("jdbc:mariadb://localhost:3306/test?sslMode=" + sslMode);

      TlsContext first = tlsContext(conf);
      assertSame(first, tlsContext(conf), sslMode);
      assertSame(first.socketFactory(), tlsContext(conf).socketFactory(), sslMode);
    }
  }

  @Test
  void contextIsSharedForAllHostsOfAConfiguration() throws SQLException {
    // JSSE keeps the sessions of a context by host and port
    Configuration conf =
        Configuration.parse(
            "jdbc:mariadb:sequential://host1:3306,host2:3307/test?sslMode=verify-full");

    assertSame(
        tlsContext(conf, conf.addresses().get(0)), tlsContext(conf, conf.addresses().get(1)));
  }

  @Test
  void anotherConfigurationHasAnotherContext() throws SQLException {
    // nothing is kept outside the Configuration object: an equal one, a rebuilt one, start again
    String url = "jdbc:mariadb://localhost:3306/test?sslMode=verify-full";
    Configuration conf = Configuration.parse(url);
    TlsContext context = tlsContext(conf);

    assertNotSame(context, tlsContext(Configuration.parse(url)));
    assertNotSame(context, tlsContext(conf.toBuilder().build()));
    assertSame(context, tlsContext(conf));
  }

  @Test
  void cloneWithOtherCredentialsSharesTheContext() throws SQLException {
    // DataSource.getConnection(user, password) connects with such a clone: credentials do not
    // change the TLS context, the TLS sessions of the servers can be resumed
    Configuration conf =
        Configuration.parse("jdbc:mariadb://localhost:3306/test?sslMode=verify-full");
    TlsContext context = tlsContext(conf);

    Configuration clone = conf.clone("other", "pwd");
    assertSame(context, tlsContext(clone));
    assertSame(context, tlsContext(clone.clone("another", null)));
    assertSame(context, tlsContext(conf));

    // also when the clone is the first one to connect
    Configuration conf2 =
        Configuration.parse("jdbc:mariadb://localhost:3306/test?sslMode=verify-full");
    assertSame(tlsContext(conf2.clone("other", "pwd")), tlsContext(conf2));
  }

  @Test
  void contextIsPerSslModeOfHost() throws SQLException {
    Configuration conf =
        Configuration.parse(
            "jdbc:mariadb:sequential://address=(host=host1)(port=3306),"
                + "address=(host=host2)(port=3306)(sslMode=trust)/test?sslMode=verify-full");
    HostAddress verifying = conf.addresses().get(0);
    HostAddress trusting = conf.addresses().get(1);

    TlsContext verifyingContext = tlsContext(conf, verifying);
    TlsContext trustingContext = tlsContext(conf, trusting);

    assertNotSame(verifyingContext, trustingContext);
    assertSame(verifyingContext, tlsContext(conf, verifying));
    assertSame(trustingContext, tlsContext(conf, trusting));
  }

  @Test
  void replacedCertificateFileGivesANewContext(@TempDir Path tmp) throws SQLException, IOException {
    Path cert = tmp.resolve("ca.pem");
    Files.write(cert, PEM.getBytes(StandardCharsets.UTF_8));
    Configuration conf =
        Configuration.parse(
            "jdbc:mariadb://localhost:3306/test?sslMode=verify-ca&serverSslCert=" + cert);

    TlsContext first = tlsContext(conf);
    assertSame(first, tlsContext(conf), "unchanged file must keep the context");

    // on-disk rotation: the TLS plugin gives a new trust manager, sessions of the previous trust
    // material must not be resumed
    cert.toFile().setLastModified(cert.toFile().lastModified() - 60_000L);

    TlsContext second = tlsContext(conf);
    assertNotSame(first, second, "replacing the certificate file must give a new context");
    assertSame(second, tlsContext(conf));
  }

  @Test
  void noSharedContextWhenTlsCacheIsDisabled() throws SQLException {
    // disableSslContextCache makes the TLS plugin build new managers for each connection: each one
    // then has its own context, i.e. no TLS session is resumed
    Configuration conf =
        Configuration.parse(
            "jdbc:mariadb://localhost:3306/test?sslMode=verify-full&disableSslContextCache=true");

    assertNotSame(tlsContext(conf), tlsContext(conf));
  }

  @Test
  void noSharedContextWithoutHostName() throws SQLException {
    // nothing identifies the server a TLS session belongs to
    Configuration conf =
        Configuration.parse("jdbc:mariadb://address=(localSocket=/tmp/s.sock)/test?sslMode=trust");

    assertNotSame(tlsContext(conf), tlsContext(conf));
  }

  @Test
  void contextIsBuiltWithItsVeryManagers() throws SQLException {
    Configuration conf = Configuration.parse("jdbc:mariadb://localhost:3306/test?sslMode=trust");
    ExceptionFactory exceptionFactory = new ExceptionFactory(conf, conf.addresses().get(0));
    TrustManager trustManager = new MariaDbX509TrustingManager();
    TlsContext context = new TlsContext(null, new TrustManager[] {trustManager}, exceptionFactory);

    assertTrue(context.isBuiltWith(null, new TrustManager[] {trustManager}));
    assertFalse(context.isBuiltWith(null, new TrustManager[] {new MariaDbX509TrustingManager()}));
    assertFalse(context.isBuiltWith(new KeyManager[0], new TrustManager[] {trustManager}));
    assertFalse(context.isBuiltWith(null, null));
    assertFalse(context.isBuiltWith(null, new TrustManager[0]));
  }
}
