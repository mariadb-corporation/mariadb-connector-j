// SPDX-License-Identifier: LGPL-2.1-or-later
// Copyright (c) 2012-2014 Monty Program Ab
// Copyright (c) 2015-2026 MariaDB plc
package org.mariadb.jdbc.plugin.authentication.standard;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.security.spec.InvalidKeySpecException;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import javax.crypto.SecretKey;
import javax.crypto.SecretKeyFactory;
import javax.crypto.spec.PBEKeySpec;
import org.mariadb.jdbc.HostAddress;
import org.mariadb.jdbc.client.Context;
import org.mariadb.jdbc.client.ReadableByteBuf;
import org.mariadb.jdbc.client.socket.Reader;
import org.mariadb.jdbc.client.socket.Writer;
import org.mariadb.jdbc.plugin.AuthenticationPlugin;
import org.mariadb.jdbc.plugin.Credential;
import org.mariadb.jdbc.util.StringUtils;

/** Parsec password plugin */
public class ParsecPasswordPlugin implements AuthenticationPlugin {

  /**
   * Deliberately conservative PBKDF2-HMAC-SHA512 throughput reference: 262144 rounds measured in
   * 225ms. Used to convert the connection time budget into a maximum iteration factor.
   */
  private static final long PBKDF2_REFERENCE_ROUNDS = 262_144L;

  private static final long PBKDF2_REFERENCE_MS = 225L;

  /** Time budget used when connectTimeout is disabled (zero). */
  private static final int DEFAULT_CONNECT_BUDGET_MS = 10_000;

  /**
   * Absolute ceiling, whatever the time budget: a factor of 22 would overflow the {@code 1024 <<
   * iterations} round count.
   */
  private static final int MAX_ITERATION_FACTOR = 20;

  /** Length of the server nonce, and of the client one. */
  private static final int NONCE_LENGTH = 32;

  /** Maximum number of accounts whose derived key is kept. */
  private static final int KEY_CACHE_SIZE = 128;

  /**
   * Derived keys of the accounts already used, least recently used evicted first. Deriving the key
   * is, on purpose, what costs in this authentication: PBKDF2 with 262144 rounds for a server
   * default configuration. Keeping it, with the ext-salt it has been derived with, permits the
   * following connections of the same account to sign the server nonce at once, without asking the
   * server for the ext-salt (MDEV-34846) nor deriving the key again.
   */
  private static final Map<String, DerivedKey> KEY_CACHE =
      Collections.synchronizedMap(
          new LinkedHashMap<String, DerivedKey>(16, 0.75f, true) {
            private static final long serialVersionUID = 1L;

            @Override
            protected boolean removeEldestEntry(Map.Entry<String, DerivedKey> eldest) {
              return size() > KEY_CACHE_SIZE;
            }
          });

  private final String authenticationData;
  private final byte[] seed;
  private final String cacheKey;
  private byte[] hash;

  /** Key derived from a password. */
  private static final class DerivedKey {
    private final byte[] extSalt;
    private final byte[] expandedKey;
    private final byte[] publicKey;

    /**
     * Constructor.
     *
     * @param extSalt ext-salt the key has been derived with: 'P', iteration factor, salt
     * @param expandedKey Ed25519 expanded private key
     * @param publicKey Ed25519 raw public key
     */
    DerivedKey(byte[] extSalt, byte[] expandedKey, byte[] publicKey) {
      this.extSalt = extSalt;
      this.expandedKey = expandedKey;
      this.publicKey = publicKey;
    }

    byte[] extSalt() {
      return extSalt;
    }

    byte[] expandedKey() {
      return expandedKey;
    }

    byte[] publicKey() {
      return publicKey;
    }
  }

  /**
   * Initialization, without any account information: nothing is kept from one connection to the
   * next.
   *
   * @param authenticationData authentication data (password/token)
   * @param seed server provided seed
   */
  public ParsecPasswordPlugin(String authenticationData, byte[] seed) {
    this.seed = seed;
    this.authenticationData = authenticationData;
    this.cacheKey = null;
  }

  /**
   * Initialization.
   *
   * @param credential account credential
   * @param seed server provided seed
   * @param hostAddress host address
   */
  public ParsecPasswordPlugin(Credential credential, byte[] seed, HostAddress hostAddress) {
    this.seed = seed;
    this.authenticationData = credential.getPassword();
    this.cacheKey = cacheKey(credential, hostAddress);
  }

  /**
   * Identifier of an account in the derived key cache. The password is part of it, for a connection
   * using another password to never sign with a key that is not its own, and it is hashed, the
   * cache not having to hold passwords.
   *
   * @param credential account credential
   * @param hostAddress host address
   * @return cache key, null when the account is not known enough to be cached
   */
  static String cacheKey(Credential credential, HostAddress hostAddress) {
    if (credential.getUser() == null || credential.getPassword() == null || hostAddress == null) {
      return null;
    }
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      for (String part :
          new String[] {hostAddress.toString(), credential.getUser(), credential.getPassword()}) {
        byte[] bytes = part.getBytes(StandardCharsets.UTF_8);
        // length prefixed, for ("ab", "c") and ("a", "bc") to differ
        digest.update(
            new byte[] {
              (byte) (bytes.length >>> 24),
              (byte) (bytes.length >>> 16),
              (byte) (bytes.length >>> 8),
              (byte) bytes.length
            });
        digest.update(bytes);
      }
      return StringUtils.byteArrayToHexString(digest.digest());
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 MessageDigest expected to be available", e);
    }
  }

  /** Forget every derived key. */
  static void clearKeyCache() {
    KEY_CACHE.clear();
  }

  private DerivedKey cachedKey() {
    return cacheKey == null ? null : KEY_CACHE.get(cacheKey);
  }

  /**
   * Indicate if the server accepts a signed nonce it has not been asked the ext-salt for
   * (MDEV-34846). Servers before that only accept an empty packet first, and fail the
   * authentication for anything else: there is no capability to rely on, only the version.
   *
   * @param context connection context
   * @return true if the ext-salt request can be skipped
   */
  static boolean canSkipExtSaltRequest(Context context) {
    return context.getVersion().isMariaDBServer()
        && context.getVersion().versionGreaterOrEqual(13, 3, 0);
  }

  /**
   * Answer in the handshake response, when the server proposes parsec in its initial handshake. The
   * signed nonce is sent at once when the key of this account is known, an empty answer requesting
   * the ext-salt if not.
   *
   * @param context connection context
   * @return authentication data
   */
  @Override
  public byte[] handshakeResponse(Context context) throws SQLException {
    // a seed of another length is not a parsec nonce, but the data of another plugin
    if (seed.length != NONCE_LENGTH) return null;
    DerivedKey key = canSkipExtSaltRequest(context) ? cachedKey() : null;
    return key == null ? new byte[0] : signedResponse(key);
  }

  /**
   * Server answered to the handshake response with the ext-salt: either it was requested, or the
   * server does not accept the key the nonce has been signed with.
   *
   * @param buf ext-salt packet
   * @param out out stream
   * @param in in stream
   * @param context connection context
   * @return response packet
   */
  @Override
  public ReadableByteBuf processHandshakeData(
      ReadableByteBuf buf, Writer out, Reader in, Context context)
      throws SQLException, IOException {
    return answerExtSalt(buf, out, in, context);
  }

  /**
   * Process parsec password plugin authentication. see <a
   * href="https://mariadb.com/kb/en/connection/#parsec-plugin">parsec-plugin</a>
   *
   * @param out out stream
   * @param in in stream
   * @param context connection context
   * @param sslFingerPrintValidation true if SSL certificate fingerprint validation is enabled
   * @return response packet
   * @throws IOException if socket error
   */
  public ReadableByteBuf process(
      Writer out, Reader in, Context context, boolean sslFingerPrintValidation)
      throws SQLException, IOException {

    DerivedKey key = canSkipExtSaltRequest(context) ? cachedKey() : null;
    if (key == null) {
      // request ext-salt
      out.writeEmptyPacket();
    } else {
      // key is already known: sign at once, saving the ext-salt round-trip
      out.writeBytes(signedResponse(key));
      out.flush();
    }

    ReadableByteBuf buf = in.readReusablePacket();
    switch (buf.getByte() & 0xFF) {
      case 0x00:
      case 0xFE:
      case 0xFF:
        // OK, authentication switch or error: not for this plugin. The ext-salt never begins
        // with one of those, the server escaping them with a 0x01 byte.
        return buf;
      default:
        // ext-salt, requested or sent by a server that does not accept the signature
        return answerExtSalt(buf, out, in, context);
    }
  }

  /**
   * Derive the key from the ext-salt the server sent, and answer with the signed nonce.
   *
   * @param buf ext-salt packet
   * @param out out stream
   * @param in in stream
   * @param context connection context
   * @return response packet
   */
  private ReadableByteBuf answerExtSalt(ReadableByteBuf buf, Writer out, Reader in, Context context)
      throws SQLException, IOException {

    byte firstByte = 0;
    int iterations = 100;

    if (buf.getByte() == 0x01) buf.skip();

    if (buf.readableBytes() > 2) {
      firstByte = buf.readByte();
      iterations = buf.readUnsignedByte();
    }

    if (firstByte != 0x50) {
      // expected 'P' for KDF algorithm (PBKDF2)
      throw new SQLException("Wrong parsec authentication format", "S1009");
    }

    // a rogue server must not be able to pin a client core for minutes: the PBKDF2 cost is
    // computed before authentication completes, without any interruptible socket read.
    int budgetMs = connectBudgetMs(context.getConf().connectTimeout());
    int maxIterations = maxIterationFactor(budgetMs);
    if (iterations > maxIterations) {
      throw new SQLException(
          String.format(
              "Wrong parsec authentication format: server requested iteration factor %s (%s PBKDF2"
                  + " rounds), maximum permitted is %s for a connection time budget of %sms",
              iterations, 1024L << iterations, maxIterations, budgetMs),
          "S1009");
    }

    byte[] salt = new byte[buf.readableBytes()];
    buf.readBytes(salt);
    byte[] extSalt = combineArray(new byte[] {(byte) 'P', (byte) iterations}, salt);

    try {
      // a key derived with this very ext-salt does not have to be derived again
      DerivedKey key = cachedKey();
      if (key == null || !Arrays.equals(key.extSalt(), extSalt)) {
        char[] password =
            this.authenticationData == null ? new char[0] : this.authenticationData.toCharArray();

        // hash password with PBKDF2: the 256-bit result is the Ed25519 secret seed
        PBEKeySpec spec = new PBEKeySpec(password, salt, 1024 << iterations, 256);
        SecretKey secretKey =
            SecretKeyFactory.getInstance("PBKDF2WithHmacSHA512").generateSecret(spec);
        byte[] expandedKey = Ed25519Signer.expand(secretKey.getEncoded());

        key = new DerivedKey(extSalt, expandedKey, Ed25519Signer.publicKey(expandedKey));
        if (cacheKey != null) KEY_CACHE.put(cacheKey, key);
      }

      // send result to server
      out.writeBytes(signedResponse(key));
      out.flush();

      return in.readReusablePacket();

    } catch (NoSuchAlgorithmException | InvalidKeySpecException e) {
      // not expected
      throw new SQLException("Error during parsec authentication", e);
    }
  }

  /**
   * Client answer: a client nonce, followed by the signature of the server nonce and of the client
   * nonce.
   *
   * @param key derived key to sign with
   * @return client nonce (32 bytes) + signature (64 bytes)
   */
  private byte[] signedResponse(DerivedKey key) throws SQLException {
    hash = combineArray(key.extSalt(), key.publicKey());
    try {
      // generate client nonce
      byte[] clientScramble = new byte[NONCE_LENGTH];
      SecureRandom.getInstanceStrong().nextBytes(clientScramble);

      // sign concatenation of server nonce + client nonce with private key
      byte[] signature =
          Ed25519Signer.sign(
              key.expandedKey(), key.publicKey(), combineArray(seed, clientScramble));
      return combineArray(clientScramble, signature);
    } catch (NoSuchAlgorithmException e) {
      // not expected
      throw new SQLException("Error during parsec authentication", e);
    }
  }

  /**
   * Connection time budget the PBKDF2 hashing must fit in: the configured connectTimeout, or a
   * default budget when connectTimeout is disabled (zero).
   *
   * @param connectTimeout configured connect timeout, in milliseconds
   * @return time budget in milliseconds
   */
  static int connectBudgetMs(int connectTimeout) {
    return connectTimeout > 0 ? connectTimeout : DEFAULT_CONNECT_BUDGET_MS;
  }

  /**
   * Maximum iteration factor a server may request, derived from the connection time budget. The
   * factor is an exponent: hashing costs {@code 1024 << factor} PBKDF2-HMAC-SHA512 rounds, which
   * are computed before authentication completes, with no interruptible socket read in between. The
   * bound therefore scales with connectTimeout: a client declaring a longer budget permits a larger
   * factor (100ms&rarr;6, 2500ms&rarr;11, 10s&rarr;13, 30s&rarr;15).
   *
   * @param budgetMs connection time budget, in milliseconds
   * @return maximum permitted iteration factor
   */
  static int maxIterationFactor(int budgetMs) {
    long maxRounds = PBKDF2_REFERENCE_ROUNDS * budgetMs / PBKDF2_REFERENCE_MS;
    long factorBase = maxRounds / 1024L;
    if (factorBase < 1) return 0;
    // floor(log2(factorBase))
    int factor = 63 - Long.numberOfLeadingZeros(factorBase);
    return Math.min(factor, MAX_ITERATION_FACTOR);
  }

  public boolean isMitMProof() {
    return true;
  }

  /**
   * Return Hash
   *
   * @param credential Credential
   * @return hash
   */
  public byte[] hash(Credential credential) {
    return hash;
  }

  private byte[] combineArray(byte[] arr1, byte[] arr2) {
    byte[] combined = new byte[arr1.length + arr2.length];
    System.arraycopy(arr1, 0, combined, 0, arr1.length);
    System.arraycopy(arr2, 0, combined, arr1.length, arr2.length);
    return combined;
  }
}
