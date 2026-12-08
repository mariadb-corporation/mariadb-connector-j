// SPDX-License-Identifier: LGPL-2.1-or-later
// Copyright (c) 2012-2014 Monty Program Ab
// Copyright (c) 2015-2026 MariaDB plc
package org.mariadb.jdbc.client.tls;

import java.security.cert.CertificateException;
import java.sql.SQLException;
import javax.net.ssl.KeyManager;
import javax.net.ssl.SSLSession;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManager;
import org.mariadb.jdbc.export.ExceptionFactory;
import org.mariadb.jdbc.plugin.TlsSocketPlugin;

/**
 * TLS context of connections: an {@code SSLContext}, seen as the socket factory it gives, and the
 * key and trust managers it has been initialized with.
 *
 * <p>JSSE keeps the TLS sessions in the {@code SSLContext}: connections that use the same TLS
 * context resume the TLS session of a previous connection to the same host and port, without any
 * other handling. A {@link org.mariadb.jdbc.Configuration} holds the context of its connections.
 */
public final class TlsContext {

  private final KeyManager[] keyManagers;
  private final TrustManager[] trustManagers;
  private final SSLSocketFactory socketFactory;

  /**
   * Creates a new {@code SSLContext} with the given managers.
   *
   * @param keyManagers key managers (maybe null)
   * @param trustManagers trust managers
   * @param exceptionFactory exception factory
   * @throws SQLException if the SSL context cannot be initialized
   */
  public TlsContext(
      KeyManager[] keyManagers, TrustManager[] trustManagers, ExceptionFactory exceptionFactory)
      throws SQLException {
    this.keyManagers = keyManagers;
    this.trustManagers = trustManagers;
    this.socketFactory =
        TlsSocketPlugin.newSslSocketFactory(keyManagers, trustManagers, exceptionFactory);
  }

  /**
   * Socket factory of the context.
   *
   * @return socket factory
   */
  public SSLSocketFactory socketFactory() {
    return socketFactory;
  }

  /**
   * Has this context been initialized with these very managers. A TLS plugin that gives other
   * managers (a trust store replaced on disk, a plugin that builds new ones for each connection)
   * needs another context.
   *
   * @param keyManagers key managers (maybe null)
   * @param trustManagers trust managers
   * @return true if the managers are the ones of this context
   */
  public boolean isBuiltWith(KeyManager[] keyManagers, TrustManager[] trustManagers) {
    return same(this.keyManagers, keyManagers) && same(this.trustManagers, trustManagers);
  }

  private static boolean same(Object[] current, Object[] other) {
    if (current == other) return true;
    if (current == null || other == null || current.length != other.length) return false;
    for (int i = 0; i < current.length; i++) {
      if (current[i] != other[i]) return false;
    }
    return true;
  }

  /**
   * Fingerprint of the server certificate of a connection, when the identity of the server remains
   * to be validated during authentication. To be asked after every handshake, the TLS session being
   * a new or a resumed one.
   *
   * @param session TLS session of the connection, once the handshake is done
   * @return fingerprint to validate, null when the handshake has fully validated the server
   * @throws CertificateException if the certificate of the session cannot be accepted
   * @see MariaDbX509DeferredIdentityTrustManager#fingerprintToValidate(SSLSession)
   */
  public byte[] fingerprintToValidate(SSLSession session) throws CertificateException {
    if (trustManagers != null
        && trustManagers.length > 0
        && trustManagers[0] instanceof MariaDbX509DeferredIdentityTrustManager deferredIdentity) {
      return deferredIdentity.fingerprintToValidate(session);
    }
    return null;
  }
}
