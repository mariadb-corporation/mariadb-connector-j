/*
 * Copyright (c) 2026 MariaDB Corporation Ab
 *
 * This library is free software; you can redistribute it and/or modify it under
 * the terms of the GNU Lesser General Public License as published by the Free
 * Software Foundation; either version 2.1 of the License, or (at your option)
 * any later version.
 *
 * This library is distributed in the hope that it will be useful, but WITHOUT
 * ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or FITNESS
 * FOR A PARTICULAR PURPOSE. See the GNU Lesser General Public License for more
 * details.
 *
 * You should have received a copy of the GNU Lesser General Public License along
 * with this library; if not, write to Free Software Foundation, Inc., 51 Franklin
 * Street, Fifth Floor, Boston, MA 02110-1301, USA.
 */

package org.mariadb.jdbc.unit.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

public class RedirectByDefaultSslTest {

  private static final int CLIENT_LONG_PASSWORD = 0x00000001;
  private static final int CLIENT_FOUND_ROWS = 0x00000002;
  private static final int CLIENT_LONG_FLAG = 0x00000004;
  private static final int CLIENT_PROTOCOL_41 = 0x00000200;
  private static final int CLIENT_TRANSACTIONS = 0x00002000;
  private static final int CLIENT_SECURE_CONNECTION = 0x00008000;
  private static final int CLIENT_MULTI_STATEMENTS = 0x00010000;
  private static final int CLIENT_MULTI_RESULTS = 0x00020000;
  private static final int CLIENT_PLUGIN_AUTH = 0x00080000;
  private static final int CLIENT_CONNECT_ATTRS = 0x00100000;
  private static final int CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA = 0x00200000;
  private static final int CLIENT_SESSION_TRACK = 0x00800000;

  @Test
  public void doesNotFollowRedirectByDefaultOnPerHostSslDowngrade() throws Exception {
    try (FakeServer target = new FakeServer(null)) {
      String redirectUrl = "mariadb://127.0.0.1:" + target.port() + "/test";
      try (FakeServer source = new FakeServer(redirectUrl);
          Connection connection = DriverManager.getConnection(url(source, false))) {
        assertNotNull(connection);
        assertEquals(0, target.accepts());
      }
    }
  }

  @Test
  public void followsRedirectWhenPermitRedirectIsExplicit() throws Exception {
    try (FakeServer target = new FakeServer(null)) {
      String redirectUrl = "mariadb://127.0.0.1:" + target.port() + "/test";
      try (FakeServer source = new FakeServer(redirectUrl);
          Connection connection = DriverManager.getConnection(url(source, true))) {
        assertNotNull(connection);
        assertEquals(1, target.accepts());
      }
    }
  }

  private static String url(FakeServer source, boolean permitRedirect) {
    return "jdbc:mariadb://address=(host=127.0.0.1)(port="
        + source.port()
        + ")(sslMode=disable)/test?user=root&password=secret&sslMode=verify-full"
        + "&timezone=disable&connectTimeout=5000&socketTimeout=5000"
        + (permitRedirect ? "&permitRedirect=true" : "");
  }

  private static final class FakeServer implements AutoCloseable {
    private final ServerSocket serverSocket;
    private final String redirectUrl;
    private final AtomicInteger accepts = new AtomicInteger();
    private volatile boolean closed;

    FakeServer(String redirectUrl) throws IOException {
      this.serverSocket = new ServerSocket(0);
      this.redirectUrl = redirectUrl;
      Thread thread = new Thread(this::acceptLoop, "redirect-fake-server");
      thread.setDaemon(true);
      thread.start();
    }

    int port() {
      return serverSocket.getLocalPort();
    }

    int accepts() {
      return accepts.get();
    }

    private void acceptLoop() {
      while (!closed) {
        try (Socket socket = serverSocket.accept()) {
          accepts.incrementAndGet();
          socket.setSoTimeout(5000);
          handle(socket);
        } catch (IOException e) {
          if (closed) {
            return;
          }
        }
      }
    }

    private void handle(Socket socket) throws IOException {
      InputStream in = socket.getInputStream();
      OutputStream out = socket.getOutputStream();
      writePacket(out, 0, handshake());
      Packet auth = readPacket(in);
      if (auth == null) {
        return;
      }
      writePacket(out, auth.sequence + 1, okPacket(redirectUrl));
      Packet packet;
      while ((packet = readPacket(in)) != null) {
        if (packet.payload.length > 0 && packet.payload[0] == 0x01) {
          return;
        }
        writePacket(out, packet.sequence + 1, okPacket(null));
      }
    }

    @Override
    public void close() throws IOException {
      closed = true;
      serverSocket.close();
    }
  }

  private static final class Packet {
    private final int sequence;
    private final byte[] payload;

    Packet(int sequence, byte[] payload) {
      this.sequence = sequence;
      this.payload = payload;
    }
  }

  private static Packet readPacket(InputStream in) throws IOException {
    byte[] header = readFully(in, 4);
    if (header == null) {
      return null;
    }
    int length = (header[0] & 0xff) | ((header[1] & 0xff) << 8) | ((header[2] & 0xff) << 16);
    byte[] payload = readFully(in, length);
    if (payload == null) {
      return null;
    }
    return new Packet(header[3] & 0xff, payload);
  }

  private static byte[] readFully(InputStream in, int length) throws IOException {
    byte[] bytes = new byte[length];
    int offset = 0;
    while (offset < length) {
      int read = in.read(bytes, offset, length - offset);
      if (read < 0) {
        return null;
      }
      offset += read;
    }
    return bytes;
  }

  private static void writePacket(OutputStream out, int sequence, byte[] payload)
      throws IOException {
    out.write(payload.length & 0xff);
    out.write((payload.length >> 8) & 0xff);
    out.write((payload.length >> 16) & 0xff);
    out.write(sequence & 0xff);
    out.write(payload);
    out.flush();
  }

  private static byte[] handshake() throws IOException {
    int capabilities =
        CLIENT_LONG_PASSWORD
            | CLIENT_FOUND_ROWS
            | CLIENT_LONG_FLAG
            | CLIENT_PROTOCOL_41
            | CLIENT_TRANSACTIONS
            | CLIENT_SECURE_CONNECTION
            | CLIENT_MULTI_STATEMENTS
            | CLIENT_MULTI_RESULTS
            | CLIENT_PLUGIN_AUTH
            | CLIENT_CONNECT_ATTRS
            | CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA
            | CLIENT_SESSION_TRACK;
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    out.write(10);
    writeNullTerminated(out, "11.4.2-MariaDB");
    writeInt(out, 1);
    out.write("12345678".getBytes(StandardCharsets.US_ASCII));
    out.write(0);
    writeShort(out, capabilities & 0xffff);
    out.write(33);
    writeShort(out, 2);
    writeShort(out, (capabilities >> 16) & 0xffff);
    out.write(21);
    out.write(new byte[10]);
    out.write("abcdefghijkl".getBytes(StandardCharsets.US_ASCII));
    out.write(0);
    writeNullTerminated(out, "mysql_native_password");
    writeInt(out, 0);
    return out.toByteArray();
  }

  private static byte[] okPacket(String redirectUrl) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    out.write(0);
    out.write(0);
    out.write(0);
    if (redirectUrl == null) {
      writeShort(out, 2);
      writeShort(out, 0);
      out.write(0);
      return out.toByteArray();
    }
    writeShort(out, 0x4002);
    writeShort(out, 0);
    out.write(0);
    ByteArrayOutputStream entry = new ByteArrayOutputStream();
    writeLengthEncoded(entry, "redirect_url".getBytes(StandardCharsets.UTF_8));
    writeLengthEncoded(entry, redirectUrl.getBytes(StandardCharsets.UTF_8));
    ByteArrayOutputStream block = new ByteArrayOutputStream();
    block.write(0);
    writeLengthEncoded(block, entry.toByteArray());
    writeLengthEncoded(out, block.toByteArray());
    return out.toByteArray();
  }

  private static void writeLengthEncoded(ByteArrayOutputStream out, byte[] bytes) {
    if (bytes.length < 251) {
      out.write(bytes.length);
    } else {
      out.write(0xfc);
      writeShort(out, bytes.length);
    }
    out.write(bytes, 0, bytes.length);
  }

  private static void writeNullTerminated(ByteArrayOutputStream out, String value)
      throws IOException {
    out.write(value.getBytes(StandardCharsets.US_ASCII));
    out.write(0);
  }

  private static void writeShort(ByteArrayOutputStream out, int value) {
    out.write(value & 0xff);
    out.write((value >> 8) & 0xff);
  }

  private static void writeInt(ByteArrayOutputStream out, int value) {
    out.write(value & 0xff);
    out.write((value >> 8) & 0xff);
    out.write((value >> 16) & 0xff);
    out.write((value >> 24) & 0xff);
  }
}
