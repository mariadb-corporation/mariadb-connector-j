// SPDX-License-Identifier: LGPL-2.1-or-later
// Copyright (c) 2012-2014 Monty Program Ab
// Copyright (c) 2015-2026 MariaDB Corporation Ab
package org.mariadb.jdbc.unit.message.server;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import org.junit.jupiter.api.Test;
import org.mariadb.jdbc.client.impl.StandardReadableByteBuf;
import org.mariadb.jdbc.message.server.InitialHandshakePacket;

/**
 * The authentication plugin data of the initial handshake is the one of the plugin the server
 * proposes: it has the length the server declares, the plugin name following it immediately.
 */
public class InitialHandshakePacketTest {

  private static final int CLIENT_PROTOCOL_41 = 512;
  private static final int SECURE_CONNECTION = 32768;
  private static final int PLUGIN_AUTH = 1 << 19;

  /** mysql_native_password: 20 bytes scramble, and a terminator the declared length covers */
  @Test
  public void nativePasswordScramble() {
    byte[] scramble = data(20);
    InitialHandshakePacket handshake = decode(Arrays.copyOf(scramble, 21), "mysql_native_password");

    assertArrayEquals(scramble, handshake.getSeed());
    assertArrayEquals(scramble, handshake.getScramble());
    assertEquals("mysql_native_password", handshake.getAuthenticationPluginType());
  }

  /** parsec, or ed25519: 32 bytes nonce without terminator */
  @Test
  public void nonceOfProposedPlugin() {
    byte[] nonce = data(32);
    // last byte of the nonce is where a terminator would be, was it a scramble
    nonce[31] = (byte) 0xc7;
    InitialHandshakePacket handshake = decode(nonce, "parsec");

    assertArrayEquals(nonce, handshake.getSeed());
    assertArrayEquals(Arrays.copyOf(nonce, 20), handshake.getScramble());
    assertEquals("parsec", handshake.getAuthenticationPluginType());
  }

  /** a nonce is binary: ending with 0x00 does not make it shorter */
  @Test
  public void nonceEndingWithZero() {
    byte[] nonce = data(32);
    nonce[31] = 0;
    assertArrayEquals(nonce, decode(nonce, "client_ed25519").getSeed());
  }

  /** plugin data shorter than a scramble is padded by the server to 20 bytes, not terminated */
  @Test
  public void paddedPluginData() {
    byte[] padded = data(20);
    InitialHandshakePacket handshake = decode(padded, "some_plugin");

    assertArrayEquals(padded, handshake.getSeed());
    assertEquals("some_plugin", handshake.getAuthenticationPluginType());
  }

  private static byte[] data(int length) {
    byte[] data = new byte[length];
    for (int i = 0; i < length; i++) data[i] = (byte) (i + 1);
    return data;
  }

  /** ByteArrayOutputStream.writeBytes(byte[]) does not exist before Java 11 */
  private static void writeBytes(ByteArrayOutputStream packet, byte[] bytes) {
    packet.write(bytes, 0, bytes.length);
  }

  private static InitialHandshakePacket decode(byte[] pluginData, String plugin) {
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
    byte[] bytes = packet.toByteArray();
    return InitialHandshakePacket.decode(new StandardReadableByteBuf(bytes, bytes.length));
  }
}
