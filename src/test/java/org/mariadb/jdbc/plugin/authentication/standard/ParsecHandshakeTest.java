// SPDX-License-Identifier: LGPL-2.1-or-later
// Copyright (c) 2012-2014 Monty Program Ab
// Copyright (c) 2015-2026 MariaDB plc
package org.mariadb.jdbc.plugin.authentication.standard;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicReference;
import javax.crypto.SecretKeyFactory;
import javax.crypto.spec.PBEKeySpec;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Parsec exchanges, against a scripted server checking what the driver sends:
 *
 * <ul>
 *   <li>a server proposing parsec in its initial handshake (MDEV-12320) is answered with parsec in
 *       the handshake response, not with mysql_native_password
 *   <li>the key derived for an account is kept, the following connections signing the server nonce
 *       without requesting the ext-salt (MDEV-34846), when the server is known to permit it
 * </ul>
 *
 * The scripted server closes the socket once authentication is over, so that every connection
 * attempt ends in an SQLException: what is verified is the exchange the server has seen.
 */
public class ParsecHandshakeTest {

  private static final int CLIENT_PROTOCOL_41 = 512;
  private static final int SECURE_CONNECTION = 32768;
  private static final int PLUGIN_AUTH = 1 << 19;

  private static final String USER = "parsecUser";
  private static final String PASSWORD = "heyPassw-!*20oRd";
  private static final String NEW_SERVER = "13.3.0-MariaDB";
  private static final String OLD_SERVER = "11.8.2-MariaDB";

  private static final byte[] EXT_SALT = extSalt(1);
  private static final byte[] OTHER_EXT_SALT = extSalt(50);

  @FunctionalInterface
  private interface Scenario {
    void play(InputStream in, OutputStream out) throws Exception;
  }

  /**
   * One listening socket for every scenario: the address is part of what identifies an account, a
   * key derived by a connection is only used by the connections to the same address.
   */
  private static ServerSocket server;

  @BeforeAll
  public static void listen() throws IOException {
    server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
    server.setSoTimeout(20_000);
  }

  @AfterAll
  public static void close() throws IOException {
    server.close();
    ParsecPasswordPlugin.clearKeyCache();
  }

  @BeforeEach
  public void forgetKeys() {
    ParsecPasswordPlugin.clearKeyCache();
  }

  /** server proposes parsec: the ext-salt is requested in the handshake response */
  @Test
  public void proposedParsecRequestsExtSaltInHandshakeResponse() throws Exception {
    byte[] nonce = nonce(1);
    connect(
        (in, out) -> {
          HandshakeResponse response = proposeParsec(in, out, NEW_SERVER, nonce);
          assertEquals("parsec", response.plugin);
          assertEquals(0, response.authData.length, "ext-salt request must be empty");

          out.write(framePacket(2, EXT_SALT));
          out.flush();
          assertSigned(readPacket(in), nonce, EXT_SALT);
        });
  }

  /** once the key is known, the signed nonce is sent in the handshake response itself */
  @Test
  public void proposedParsecSignsAtOnceWhenKeyIsKnown() throws Exception {
    byte[] nonce = nonce(2);
    deriveKey(NEW_SERVER);
    connect(
        (in, out) -> {
          HandshakeResponse response = proposeParsec(in, out, NEW_SERVER, nonce);
          assertEquals("parsec", response.plugin);
          assertSigned(response.authData, nonce, EXT_SALT);
        });
  }

  /** a server refusing the known key sends its ext-salt: the key is derived again */
  @Test
  public void refusedKeyIsDerivedAgain() throws Exception {
    byte[] nonce = nonce(3);
    deriveKey(NEW_SERVER);
    connect(
        (in, out) -> {
          HandshakeResponse response = proposeParsec(in, out, NEW_SERVER, nonce);
          assertSigned(response.authData, nonce, EXT_SALT);

          // account password has been set again: another salt
          out.write(framePacket(2, OTHER_EXT_SALT));
          out.flush();
          assertSigned(readPacket(in), nonce, OTHER_EXT_SALT);
        });
    // the new key replaces the previous one
    connect(
        (in, out) -> {
          HandshakeResponse response = proposeParsec(in, out, NEW_SERVER, nonce);
          assertSigned(response.authData, nonce, OTHER_EXT_SALT);
        });
  }

  /** a key is the one of an account: another user, or another password, does not use it */
  @Test
  public void keyIsNotSharedBetweenAccounts() throws Exception {
    byte[] nonce = nonce(4);
    deriveKey(NEW_SERVER);
    for (String credential :
        new String[] {
          "user=otherUser&password=" + PASSWORD, "user=" + USER + "&password=otherPassword"
        }) {
      connect(
          credential,
          (in, out) -> {
            HandshakeResponse response = proposeParsec(in, out, NEW_SERVER, nonce);
            assertEquals("parsec", response.plugin);
            assertEquals(0, response.authData.length);
          });
    }
  }

  /** authentication switch to parsec: the signed nonce answers it when the key is known */
  @Test
  public void authenticationSwitchSignsAtOnceWhenKeyIsKnown() throws Exception {
    byte[] nonce = nonce(5);
    deriveKey(NEW_SERVER);
    connect(
        (in, out) -> {
          HandshakeResponse response = proposeNative(in, out, NEW_SERVER);
          assertEquals("mysql_native_password", response.plugin);
          assertEquals(20, response.authData.length);

          out.write(framePacket(2, authSwitch("parsec", nonce)));
          out.flush();
          assertSigned(readPacket(in), nonce, EXT_SALT);
        });
  }

  /**
   * a server not having MDEV-34846 fails the authentication if the first packet is not empty: the
   * ext-salt is still requested, the known key being used if the ext-salt is the same
   */
  @Test
  public void previousServersAreAlwaysRequestedTheExtSalt() throws Exception {
    byte[] nonce = nonce(6);
    deriveKey(OLD_SERVER);
    connect(
        (in, out) -> {
          proposeNative(in, out, OLD_SERVER);
          out.write(framePacket(2, authSwitch("parsec", nonce)));
          out.flush();
          assertEquals(0, readPacket(in).length, "ext-salt request must be empty");

          out.write(framePacket(4, EXT_SALT));
          out.flush();
          assertSigned(readPacket(in), nonce, EXT_SALT);
        });
  }

  /** without password, the answer stays the one of mysql_native_password */
  @Test
  public void proposedParsecWithoutPasswordAnswersNative() throws Exception {
    connect(
        "user=" + USER,
        (in, out) -> {
          HandshakeResponse response = proposeParsec(in, out, NEW_SERVER, nonce(7));
          assertEquals("mysql_native_password", response.plugin);
          assertEquals(0, response.authData.length);
        });
  }

  /** server proposes ed25519: the signature is sent in the handshake response */
  @Test
  public void proposedEd25519SignsInHandshakeResponse() throws Exception {
    byte[] nonce = nonce(8);
    connect(
        (in, out) -> {
          out.write(framePacket(0, initialHandshake(NEW_SERVER, nonce, "client_ed25519")));
          out.flush();
          HandshakeResponse response = HandshakeResponse.parse(readPacket(in));
          assertEquals("client_ed25519", response.plugin);

          byte[] expandedKey = Ed25519Signer.expand(PASSWORD.getBytes(StandardCharsets.UTF_8));
          assertArrayEquals(
              Ed25519Signer.sign(expandedKey, Ed25519Signer.publicKey(expandedKey), nonce),
              response.authData);
        });
  }

  // ***************************************************************************************
  // scripted server
  // ***************************************************************************************

  /** a first connection, the server sending its ext-salt: the key of the account is then known */
  private static void deriveKey(String serverVersion) throws Exception {
    byte[] nonce = nonce(100);
    connect(
        (in, out) -> {
          proposeNative(in, out, serverVersion);
          out.write(framePacket(2, authSwitch("parsec", nonce)));
          out.flush();
          assertEquals(0, readPacket(in).length, "ext-salt request must be empty");
          out.write(framePacket(4, EXT_SALT));
          out.flush();
          assertSigned(readPacket(in), nonce, EXT_SALT);
        });
  }

  private static HandshakeResponse proposeParsec(
      InputStream in, OutputStream out, String serverVersion, byte[] nonce) throws IOException {
    out.write(framePacket(0, initialHandshake(serverVersion, nonce, "parsec")));
    out.flush();
    return HandshakeResponse.parse(readPacket(in));
  }

  private static HandshakeResponse proposeNative(
      InputStream in, OutputStream out, String serverVersion) throws IOException {
    // 20 bytes scramble, followed by its terminator
    byte[] scramble = Arrays.copyOf(nonce(200), 21);
    scramble[20] = 0;
    out.write(framePacket(0, initialHandshake(serverVersion, scramble, "mysql_native_password")));
    out.flush();
    return HandshakeResponse.parse(readPacket(in));
  }

  private static void connect(Scenario scenario) throws Exception {
    connect("user=" + USER + "&password=" + PASSWORD, scenario);
  }

  private static void connect(String credential, Scenario scenario) throws Exception {
    AtomicReference<Throwable> serverError = new AtomicReference<>();

    Thread serverThread =
        new Thread(
            () -> {
              try (Socket socket = server.accept()) {
                socket.setSoTimeout(20_000);
                scenario.play(socket.getInputStream(), socket.getOutputStream());
              } catch (Throwable t) {
                serverError.set(t);
              }
            },
            "scripted-parsec-server");
    serverThread.start();

    String url =
        "jdbc:mariadb://localhost:"
            + server.getLocalPort()
            + "/?"
            + credential
            + "&sslMode=disable&connectTimeout=10000";
    assertThrows(SQLException.class, () -> DriverManager.getConnection(url));
    serverThread.join(20_000);

    Throwable error = serverError.get();
    if (error instanceof Error) throw (Error) error;
    if (error != null) throw new AssertionError("scripted server failed", error);
  }

  /** client answer must be a 32 bytes nonce, and the signature of the server and client nonces */
  private static void assertSigned(byte[] answer, byte[] serverNonce, byte[] extSalt)
      throws Exception {
    assertEquals(96, answer.length, "client nonce (32) + signature (64) expected");
    byte[] message = new byte[64];
    System.arraycopy(serverNonce, 0, message, 0, 32);
    System.arraycopy(answer, 0, message, 32, 32);

    byte[] salt = Arrays.copyOfRange(extSalt, 2, extSalt.length);
    PBEKeySpec spec = new PBEKeySpec(PASSWORD.toCharArray(), salt, 1024 << extSalt[1], 256);
    byte[] expandedKey =
        Ed25519Signer.expand(
            SecretKeyFactory.getInstance("PBKDF2WithHmacSHA512").generateSecret(spec).getEncoded());
    assertArrayEquals(
        Ed25519Signer.sign(expandedKey, Ed25519Signer.publicKey(expandedKey), message),
        Arrays.copyOfRange(answer, 32, 96),
        "signature does not correspond to the ext-salt " + Arrays.toString(extSalt));
  }

  /** what the scripted server needs from the handshake response */
  private static final class HandshakeResponse {
    private final String plugin;
    private final byte[] authData;

    private HandshakeResponse(String plugin, byte[] authData) {
      this.plugin = plugin;
      this.authData = authData;
    }

    static HandshakeResponse parse(byte[] packet) {
      // capabilities (4), max packet size (4), collation (1), reserved (19), capabilities (4)
      int pos = 32;
      while (packet[pos] != 0) pos++; // user
      pos++;
      int length = packet[pos++] & 0xff;
      byte[] authData = Arrays.copyOfRange(packet, pos, pos + length);
      pos += length;
      int start = pos;
      while (packet[pos] != 0) pos++;
      return new HandshakeResponse(
          new String(packet, start, pos - start, StandardCharsets.US_ASCII), authData);
    }
  }

  /** ext-salt: 'P', iteration factor 0 (1024 rounds, for the test to be fast), 18 bytes salt */
  private static byte[] extSalt(int first) {
    byte[] extSalt = new byte[20];
    extSalt[0] = 'P';
    extSalt[1] = 0;
    for (int i = 2; i < extSalt.length; i++) extSalt[i] = (byte) (first + i);
    return extSalt;
  }

  private static byte[] nonce(int first) {
    byte[] nonce = new byte[32];
    for (int i = 0; i < nonce.length; i++) nonce[i] = (byte) (first + 3 * i + 1);
    return nonce;
  }

  /** ByteArrayOutputStream.writeBytes(byte[]) does not exist before Java 11 */
  private static void writeBytes(ByteArrayOutputStream packet, byte[] bytes) {
    packet.write(bytes, 0, bytes.length);
  }

  private static byte[] authSwitch(String plugin, byte[] data) {
    ByteArrayOutputStream packet = new ByteArrayOutputStream();
    packet.write(0xfe);
    writeBytes(packet, plugin.getBytes(StandardCharsets.US_ASCII));
    packet.write(0);
    writeBytes(packet, data);
    return packet.toByteArray();
  }

  /**
   * Initial handshake, as the server writes it: the plugin data length covers everything the plugin
   * sends, the plugin name following immediately.
   */
  private static byte[] initialHandshake(String serverVersion, byte[] pluginData, String plugin) {
    int capabilities = CLIENT_PROTOCOL_41 | SECURE_CONNECTION | PLUGIN_AUTH;
    ByteArrayOutputStream packet = new ByteArrayOutputStream();
    packet.write(0x0a); // protocol version
    writeBytes(packet, serverVersion.getBytes(StandardCharsets.US_ASCII));
    packet.write(0);
    writeBytes(packet, new byte[] {1, 0, 0, 0}); // thread id
    packet.write(pluginData, 0, 8); // plugin data, 1st part
    packet.write(0); // filler
    packet.write(capabilities & 0xff);
    packet.write((capabilities >> 8) & 0xff);
    packet.write(45); // collation
    writeBytes(packet, new byte[] {2, 0}); // status
    packet.write((capabilities >> 16) & 0xff);
    packet.write((capabilities >> 24) & 0xff);
    packet.write(pluginData.length); // plugin data length
    writeBytes(packet, new byte[6]); // filler
    writeBytes(packet, new byte[4]); // MariaDB capabilities
    packet.write(pluginData, 8, pluginData.length - 8); // plugin data, 2nd part
    writeBytes(packet, plugin.getBytes(StandardCharsets.US_ASCII));
    packet.write(0);
    return packet.toByteArray();
  }

  private static byte[] framePacket(int sequence, byte[] payload) {
    byte[] packet = new byte[payload.length + 4];
    packet[0] = (byte) payload.length;
    packet[1] = (byte) (payload.length >> 8);
    packet[2] = (byte) (payload.length >> 16);
    packet[3] = (byte) sequence;
    System.arraycopy(payload, 0, packet, 4, payload.length);
    return packet;
  }

  private static byte[] readPacket(InputStream in) throws IOException {
    // readFully fails with an EOFException when the client closes the connection
    DataInputStream data = new DataInputStream(in);
    byte[] header = new byte[4];
    data.readFully(header);
    int length = (header[0] & 0xff) | ((header[1] & 0xff) << 8) | ((header[2] & 0xff) << 16);
    byte[] payload = new byte[length];
    data.readFully(payload);
    return payload;
  }
}
