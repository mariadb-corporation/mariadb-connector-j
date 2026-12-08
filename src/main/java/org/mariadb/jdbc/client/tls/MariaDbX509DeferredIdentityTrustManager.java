// SPDX-License-Identifier: LGPL-2.1-or-later
// Copyright (c) 2012-2014 Monty Program Ab
// Copyright (c) 2015-2026 MariaDB plc
package org.mariadb.jdbc.client.tls;

import java.net.Socket;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.cert.Certificate;
import java.security.cert.CertificateEncodingException;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLSession;
import javax.net.ssl.X509ExtendedTrustManager;
import javax.net.ssl.X509TrustManager;

/**
 * TrustManager that defers server-identity validation to the authentication phase.
 *
 * <p>It delegates the standard certificate-chain check, and the endpoint identification (hostname
 * verification) that JSSE performs when {@code SSLParameters.setEndpointIdentificationAlgorithm} is
 * set, to a real {@link X509TrustManager}. When the chain cannot be validated against the trust
 * store, typically because the server presented a self-signed certificate it generated on the fly
 * (MariaDB does this when TLS is enabled but no server certificate is configured), this manager
 * does not reject the connection. Instead, it lets the handshake proceed, so the server's identity
 * can be validated later, during authentication, with the fingerprint of its certificate.
 *
 * <p>Identity is then proven cryptographically by the authentication plugin, which binds the
 * session to this exact certificate (password + scramble + certificate fingerprint). A
 * man-in-the-middle presenting a different certificate produces a different fingerprint, so
 * authentication fails: the fingerprint is what actually validates the peer, not the (self-signed)
 * certificate itself, and hostname verification is not needed on that path.
 *
 * <p>When the chain does validate, the delegate's verdict is final: a hostname mismatch is
 * rejected. Expired or not-yet-valid certificates are rejected outright on both paths. This manager
 * must only be used on connection paths that go on to perform fingerprint-based authentication.
 *
 * <p>This manager keeps nothing about the handshakes it sees, so that it can serve all the
 * connections of an {@code SSLContext}. Whether the identity of the server remains to be validated
 * is asked after the handshake, from the TLS session of the connection: {@link
 * #fingerprintToValidate(SSLSession)}. This holds for a resumed TLS session as well, for which JSSE
 * does not call the trust manager at all: the session keeps the certificate the server presented
 * when it was created, and the decision is taken again from it.
 */
public class MariaDbX509DeferredIdentityTrustManager extends X509ExtendedTrustManager {

  private final X509TrustManager internal;

  /**
   * Wraps a standard {@link X509TrustManager}, accepting a certificate chain that cannot be
   * validated normally so that identity can be verified later, during authentication.
   *
   * @param javaTrustManager real trust manager, expected to be a {@link X509ExtendedTrustManager}
   *     (the JSSE default) for endpoint identification to be performed
   */
  public MariaDbX509DeferredIdentityTrustManager(X509TrustManager javaTrustManager) {
    internal = javaTrustManager;
  }

  /**
   * Fingerprint of the server certificate of a TLS session when the identity of the server remains
   * to be validated during authentication, i.e. when the trust store does not validate the
   * certificate chain of the session.
   *
   * <p>To be asked after every handshake, the session being a new or a resumed one: the answer only
   * depends on the certificate chain the session holds and on the trust store. Endpoint
   * identification is not done again: a chain the trust store validates has gone through it during
   * the handshake that created the session, and JSSE only resumes a session for the host it has
   * been created with.
   *
   * @param session TLS session of the connection, once the handshake is done
   * @return fingerprint to validate during authentication, null when the chain validates against
   *     the trust store
   * @throws CertificateException if the session has no certificate, or an expired one
   */
  public byte[] fingerprintToValidate(SSLSession session) throws CertificateException {
    X509Certificate[] chain;
    try {
      Certificate[] peer = session.getPeerCertificates();
      chain = new X509Certificate[peer.length];
      for (int i = 0; i < peer.length; i++) {
        if (!(peer[i] instanceof X509Certificate x509)) {
          throw new CertificateException("Server certificate of the TLS session is not X.509");
        }
        chain[i] = x509;
      }
    } catch (SSLPeerUnverifiedException e) {
      throw new CertificateException("TLS session without server certificate", e);
    }
    try {
      internal.checkServerTrusted(chain, authType(session));
      return null;
    } catch (CertificateException e) {
      acceptDeferred(chain, e);
      try {
        return getThumbprint(chain[0]);
      } catch (NoSuchAlgorithmException | CertificateEncodingException ex) {
        throw e;
      }
    }
  }

  /**
   * Authentication type JSSE gives to the trust manager for the cipher suite of a session: the key
   * exchange of the suite (TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384 gives ECDHE_RSA), UNKNOWN when the
   * suite does not name one, i.e. with TLS 1.3.
   */
  private static String authType(SSLSession session) {
    String suite = session.getCipherSuite();
    if (suite == null) return "UNKNOWN";
    int start = suite.indexOf('_');
    int end = suite.indexOf("_WITH_");
    return start < 0 || end <= start ? "UNKNOWN" : suite.substring(start + 1, end);
  }

  private static byte[] getThumbprint(X509Certificate cert)
      throws NoSuchAlgorithmException, CertificateEncodingException {
    MessageDigest md = MessageDigest.getInstance("SHA-256");
    return md.digest(cert.getEncoded());
  }

  @Override
  public void checkClientTrusted(X509Certificate[] chain, String authType)
      throws CertificateException {
    internal.checkClientTrusted(chain, authType);
  }

  @Override
  public void checkClientTrusted(X509Certificate[] chain, String authType, Socket socket)
      throws CertificateException {
    if (internal instanceof X509ExtendedTrustManager extended) {
      extended.checkClientTrusted(chain, authType, socket);
    } else {
      internal.checkClientTrusted(chain, authType);
    }
  }

  @Override
  public void checkClientTrusted(X509Certificate[] chain, String authType, SSLEngine engine)
      throws CertificateException {
    if (internal instanceof X509ExtendedTrustManager extended) {
      extended.checkClientTrusted(chain, authType, engine);
    } else {
      internal.checkClientTrusted(chain, authType);
    }
  }

  @Override
  public void checkServerTrusted(X509Certificate[] chain, String authType)
      throws CertificateException {
    try {
      internal.checkServerTrusted(chain, authType);
    } catch (CertificateException e) {
      acceptDeferred(chain, e);
    }
  }

  /** Chain validation plus endpoint identification, when the socket parameters ask for it. */
  @Override
  public void checkServerTrusted(X509Certificate[] chain, String authType, Socket socket)
      throws CertificateException {
    if (!(internal instanceof X509ExtendedTrustManager extended)) {
      checkServerTrusted(chain, authType);
      return;
    }
    try {
      extended.checkServerTrusted(chain, authType, socket);
    } catch (CertificateException e) {
      rejectIdentityFailure(chain, authType, e);
      acceptDeferred(chain, e);
    }
  }

  @Override
  public void checkServerTrusted(X509Certificate[] chain, String authType, SSLEngine engine)
      throws CertificateException {
    if (!(internal instanceof X509ExtendedTrustManager extended)) {
      checkServerTrusted(chain, authType);
      return;
    }
    try {
      extended.checkServerTrusted(chain, authType, engine);
    } catch (CertificateException e) {
      rejectIdentityFailure(chain, authType, e);
      acceptDeferred(chain, e);
    }
  }

  /**
   * The extended check fails for an invalid chain or for a hostname mismatch. Only the former can
   * be deferred: when the chain alone validates, the failure is the identity check and is final.
   */
  private void rejectIdentityFailure(
      X509Certificate[] chain, String authType, CertificateException e)
      throws CertificateException {
    try {
      internal.checkServerTrusted(chain, authType);
    } catch (CertificateException chainFailure) {
      return; // chain is invalid: identity will be validated during authentication
    }
    throw e;
  }

  /**
   * A chain the trust store does not validate is accepted, its identity being validated later,
   * unless there is nothing to validate later with, or the certificate is out of its validity
   * period.
   */
  private static void acceptDeferred(X509Certificate[] chain, CertificateException e)
      throws CertificateException {
    if (chain == null || chain.length < 1) throw e;
    // The JSSE validator usually surfaces an expired/not-yet-valid certificate wrapped in a
    // generic CertificateException, so catching CertificateExpiredException is unreliable. Check
    // validity explicitly: this throws CertificateExpired/NotYetValidException and rejects the
    // connection, even on the deferred-validation path.
    chain[0].checkValidity();
  }

  @Override
  public X509Certificate[] getAcceptedIssuers() {
    return new X509Certificate[0];
  }
}
