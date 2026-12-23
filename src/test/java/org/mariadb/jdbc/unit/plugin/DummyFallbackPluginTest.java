// SPDX-License-Identifier: LGPL-2.1-or-later
// Copyright (c) 2012-2014 Monty Program Ab
// Copyright (c) 2015-2026 MariaDB Corporation Ab
package org.mariadb.jdbc.unit.plugin;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.EOFException;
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
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mariadb.jdbc.plugin.authentication.standard.DummyFallbackPlugin;
import org.mariadb.jdbc.plugin.authentication.standard.NativePasswordPlugin;

/**
 * Answer of the driver to an authentication plugin it does not know, against a scripted server:
 * what matters is the packets the driver sends, a real server not being needed for that.
 */
public class DummyFallbackPluginTest {

  private static final int CLIENT_PROTOCOL_41 = 512;
  private static final int SECURE_CONNECTION = 32768;
  private static final int PLUGIN_AUTH = 1 << 19;

  private static final String PASSWORD = "heyPassw-!*20oRd";
  private static final String UNKNOWN_PLUGIN = "some_unknown_plugin";
  private static final String UNSUPPORTED_MESSAGE =
      "Client does not support authentication protocol requested by server. plugin type was = '"
          + UNKNOWN_PLUGIN
          + "'";

  @FunctionalInterface
  private interface Scenario {
    void play(InputStream in, OutputStream out) throws Exception;
  }

  private static ServerSocket server;

  @BeforeAll
  public static void listen() throws IOException {
    server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
    server.setSoTimeout(20_000);
  }

  @AfterAll
  public static void close() throws IOException {
    server.close();
  }

  /**
   * server proposes a plugin the driver does not know: nothing is answered in the handshake
   * response, the plugin of the account being then requested with an authentication switch
   */
  @Test
  public void unknownPluginProposedInHandshake() throws Exception {
    byte[] nonce = data(32, 1);
    connect(
        (in, out) -> {
          out.write(framePacket(0, initialHandshake(nonce, UNKNOWN_PLUGIN)));
          out.flush();
          HandshakeResponse response = HandshakeResponse.parse(readPacket(in));
          assertEquals(DummyFallbackPlugin.TYPE, response.plugin);
          assertEquals(0, response.authData.length, "no authentication data must be sent");

          byte[] scramble = data(20, 50);
          out.write(framePacket(2, authSwitch(NativePasswordPlugin.TYPE, terminated(scramble))));
          out.flush();
          assertArrayEquals(
              NativePasswordPlugin.encryptPassword(PASSWORD, scramble), readPacket(in));
        });
  }

  /** a plugin the driver knows is still answered with mysql_native_password, on 20 bytes */
  @Test
  public void knownPluginProposedInHandshake() throws Exception {
    byte[] nonce = data(32, 2);
    connect(
        (in, out) -> {
          out.write(framePacket(0, initialHandshake(nonce, "client_ed25519")));
          out.flush();
          HandshakeResponse response = HandshakeResponse.parse(readPacket(in));
          assertEquals(NativePasswordPlugin.TYPE, response.plugin);
          assertArrayEquals(
              NativePasswordPlugin.encryptPassword(PASSWORD, Arrays.copyOf(nonce, 20)),
              response.authData);
        });
  }

  /**
   * account with more than one authentication method, the first one not being known: empty packets
   * are answered until the server requests the next method
   */
  @Test
  public void unknownPluginRequestedThenNextMethod() throws Exception {
    connect(
        (in, out) -> {
          proposeNative(in, out);
          out.write(framePacket(2, authSwitch(UNKNOWN_PLUGIN, data(32, 3))));
          out.flush();
          assertEquals(0, readPacket(in).length, "answer to an unknown plugin must be empty");

          // the unknown plugin continues its exchange
          out.write(framePacket(4, data(20, 4)));
          out.flush();
          assertEquals(0, readPacket(in).length, "answer to an unknown plugin must be empty");

          // that method failed, the server requests the next one
          byte[] scramble = data(20, 60);
          out.write(framePacket(6, authSwitch(NativePasswordPlugin.TYPE, terminated(scramble))));
          out.flush();
          assertArrayEquals(
              NativePasswordPlugin.encryptPassword(PASSWORD, scramble), readPacket(in));
        });
  }

  /** the server has no other method to request: the error names the plugin that is not known */
  @Test
  public void serverErrorAfterUnknownPlugin() throws Exception {
    SQLException error =
        connect(
            (in, out) -> {
              proposeNative(in, out);
              out.write(framePacket(2, authSwitch(UNKNOWN_PLUGIN, data(32, 5))));
              out.flush();
              assertEquals(0, readPacket(in).length);

              out.write(framePacket(4, errorPacket(1045, "28000", "Access denied for user")));
              out.flush();
            });
    assertEquals(UNSUPPORTED_MESSAGE, error.getMessage());
    assertEquals("08004", error.getSQLState());
    assertEquals(1251, error.getErrorCode());
    assertNotNull(error.getCause(), "server error must be kept as the cause");
    assertEquals("Access denied for user", error.getCause().getMessage());
  }

  /** a server never ending the exchange of an unknown plugin: the connection is closed */
  @Test
  public void emptyPacketsAreLimited() throws Exception {
    int[] emptyPackets = new int[1];
    SQLException error =
        connect(
            (in, out) -> {
              proposeNative(in, out);
              out.write(framePacket(2, authSwitch(UNKNOWN_PLUGIN, data(32, 6))));
              out.flush();
              emptyPackets[0] = countEmptyPackets(in, out, 4);
            });
    assertEquals(DummyFallbackPlugin.MAX_ROUND_TRIPS, emptyPackets[0]);
    assertEquals(UNSUPPORTED_MESSAGE, error.getMessage());
  }

  /**
   * the limit is the one of the whole connection: the empty answer of the handshake response, and
   * the ones to each plugin requested afterwards, are counted together
   */
  @Test
  public void emptyPacketsAreLimitedForTheWholeConnection() throws Exception {
    int[] emptyPackets = new int[2];
    SQLException error =
        connect(
            (in, out) -> {
              out.write(framePacket(0, initialHandshake(data(32, 7), UNKNOWN_PLUGIN)));
              out.flush();
              assertEquals(0, HandshakeResponse.parse(readPacket(in)).authData.length);

              // first unknown plugin: 3 empty answers
              out.write(framePacket(2, authSwitch("another_unknown_plugin", data(32, 8))));
              out.flush();
              for (int i = 0; i < 3; i++) {
                assertEquals(0, readPacket(in).length);
                emptyPackets[0]++;
                if (i < 2) {
                  out.write(framePacket(4 + 2 * i, data(20, 9)));
                  out.flush();
                }
              }

              // second unknown plugin: what remains of the limit
              out.write(framePacket(8, authSwitch(UNKNOWN_PLUGIN, data(32, 10))));
              out.flush();
              emptyPackets[1] = countEmptyPackets(in, out, 10);
            });
    assertEquals(3, emptyPackets[0]);
    // 10, less the handshake response and the 3 answers to the first plugin
    assertEquals(DummyFallbackPlugin.MAX_ROUND_TRIPS - 4, emptyPackets[1]);
    assertEquals(UNSUPPORTED_MESSAGE, error.getMessage());
  }

  // ***************************************************************************************
  // scripted server
  // ***************************************************************************************

  /**
   * Answer plugin data to every empty packet of the driver, until it closes the connection.
   *
   * @return number of empty packets the driver has sent
   */
  private static int countEmptyPackets(InputStream in, OutputStream out, int sequence)
      throws IOException {
    int count = 0;
    try {
      while (true) {
        assertEquals(0, readPacket(in).length, "answer to an unknown plugin must be empty");
        count++;
        assertTrue(count <= 100, "driver never stops answering");
        out.write(framePacket(sequence, data(20, 11)));
        out.flush();
        sequence += 2;
      }
    } catch (EOFException closed) {
      // driver closed the connection
    }
    return count;
  }

  private static void proposeNative(InputStream in, OutputStream out) throws IOException {
    byte[] scramble = data(20, 40);
    out.write(framePacket(0, initialHandshake(terminated(scramble), NativePasswordPlugin.TYPE)));
    out.flush();
    HandshakeResponse response = HandshakeResponse.parse(readPacket(in));
    assertEquals(NativePasswordPlugin.TYPE, response.plugin);
    assertArrayEquals(NativePasswordPlugin.encryptPassword(PASSWORD, scramble), response.authData);
  }

  private static SQLException connect(Scenario scenario) throws Exception {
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
            "scripted-server");
    serverThread.start();

    String url =
        "jdbc:mariadb://localhost:"
            + server.getLocalPort()
            + "/?user=someUser&password="
            + PASSWORD
            + "&sslMode=disable&connectTimeout=10000";
    SQLException error = assertThrows(SQLException.class, () -> DriverManager.getConnection(url));
    serverThread.join(20_000);

    Throwable failure = serverError.get();
    if (failure instanceof Error) throw (Error) failure;
    if (failure != null) throw new AssertionError("scripted server failed", failure);
    return error;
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

  private static byte[] data(int length, int first) {
    byte[] data = new byte[length];
    for (int i = 0; i < length; i++) data[i] = (byte) (first + 3 * i + 1);
    return data;
  }

  /** scramble of mysql_native_password, as the server sends it: followed by a 0x00 */
  private static byte[] terminated(byte[] scramble) {
    return Arrays.copyOf(scramble, scramble.length + 1);
  }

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

  private static byte[] errorPacket(int errorCode, String sqlState, String message) {
    ByteArrayOutputStream packet = new ByteArrayOutputStream();
    packet.write(0xff);
    packet.write(errorCode & 0xff);
    packet.write((errorCode >> 8) & 0xff);
    packet.write('#');
    writeBytes(packet, sqlState.getBytes(StandardCharsets.US_ASCII));
    writeBytes(packet, message.getBytes(StandardCharsets.US_ASCII));
    return packet.toByteArray();
  }

  /**
   * Initial handshake, as the server writes it: the plugin data length covers everything the plugin
   * sends, the plugin name following immediately.
   */
  private static byte[] initialHandshake(byte[] pluginData, String plugin) {
    int capabilities = CLIENT_PROTOCOL_41 | SECURE_CONNECTION | PLUGIN_AUTH;
    ByteArrayOutputStream packet = new ByteArrayOutputStream();
    packet.write(0x0a); // protocol version
    writeBytes(packet, "13.3.0-MariaDB".getBytes(StandardCharsets.US_ASCII));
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
