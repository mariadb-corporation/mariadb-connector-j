// SPDX-License-Identifier: LGPL-2.1-or-later
// Copyright (c) 2012-2014 Monty Program Ab
// Copyright (c) 2015-2026 MariaDB Corporation Ab
package org.mariadb.jdbc.message.server;

import java.util.Arrays;
import org.mariadb.jdbc.client.ReadableByteBuf;
import org.mariadb.jdbc.client.ServerVersion;
import org.mariadb.jdbc.message.ServerMessage;
import org.mariadb.jdbc.message.server.util.ServerVersionUtility;
import org.mariadb.jdbc.util.constants.Capabilities;

/**
 * Server initial handshake parser. see
 * https://mariadb.com/kb/en/connection/#initial-handshake-packet
 */
public final class InitialHandshakePacket implements ServerMessage {

  private static final String MARIADB_RPL_HACK_PREFIX = "5.5.5-";
  private static final int MIN_SEED_LENGTH = 20;

  private final long threadId;
  private final byte[] seed;
  private final long capabilities;
  private final short defaultCollation;
  private final short serverStatus;
  private final String authenticationPluginType;
  private final ServerVersion version;

  /**
   * parse result
   *
   * @param serverVersion server version
   * @param threadId server thread id
   * @param seed seed
   * @param capabilities server capabilities
   * @param defaultCollation default server collation
   * @param serverStatus server status flags
   * @param mariaDBServer is a mariadb server
   * @param authenticationPluginType default authentication plugin type
   */
  private InitialHandshakePacket(
      String serverVersion,
      long threadId,
      byte[] seed,
      long capabilities,
      short defaultCollation,
      short serverStatus,
      boolean mariaDBServer,
      String authenticationPluginType) {

    this.threadId = threadId;
    this.seed = seed;
    this.capabilities = capabilities;
    this.defaultCollation = defaultCollation;
    this.serverStatus = serverStatus;
    this.authenticationPluginType = authenticationPluginType;
    this.version = new ServerVersionUtility(serverVersion, mariaDBServer);
  }

  /**
   * parsing packet
   *
   * @param reader packet reader
   * @return Parsed packet
   */
  public static InitialHandshakePacket decode(ReadableByteBuf reader) {
    if (reader.readableBytes() < 1) {
      throw new IllegalArgumentException("malformed initial handshake packet: empty packet");
    }
    byte protocolVersion = reader.readByte();
    if (protocolVersion != 0x0a) {
      throw new IllegalArgumentException(
          String.format("Unexpected initial handshake protocol value [%s]", protocolVersion));
    }

    String serverVersion = reader.readStringNullEnd();
    // fixed-width part : thread id (4), seed (8), filler (1), capabilities (2), collation (1),
    // status (2), capabilities (2), salt length (1), filler (6), MariaDB capabilities (4)
    if (reader.readableBytes() < 31) {
      throw new IllegalArgumentException(
          "malformed initial handshake packet: "
              + reader.readableBytes()
              + " bytes after server version, at least 31 expected");
    }
    long threadId = reader.readInt();
    final byte[] seed1 = new byte[8];
    reader.readBytes(seed1);
    reader.skip();
    int serverCapabilities2FirstBytes = reader.readUnsignedShort();
    short defaultCollation = reader.readUnsignedByte();
    short serverStatus = reader.readShort();
    int serverCapabilities4FirstBytes = serverCapabilities2FirstBytes + (reader.readShort() << 16);
    // length of the whole authentication plugin data, the 8 bytes already read included
    int pluginDataLength = -1;

    if ((serverCapabilities4FirstBytes & Capabilities.PLUGIN_AUTH) != 0) {
      pluginDataLength = reader.readUnsignedByte();
    } else {
      reader.skip();
    }
    reader.skip(6);

    // MariaDB additional capabilities.
    // Filled only if MariaDB server 10.2+
    long mariaDbAdditionalCapacities = reader.readInt();
    byte[] seed;
    if ((serverCapabilities4FirstBytes & Capabilities.SECURE_CONNECTION) != 0) {
      byte[] seed2;
      if (pluginDataLength >= 0) {
        // The plugin data is not always the 20 bytes scramble followed by a 0x00 of
        // mysql_native_password: a server proposing another plugin in its handshake (MDEV-12320)
        // sends that plugin's data, i.e. a 32 bytes nonce without any terminator for parsec or
        // ed25519. The declared length covers the terminator when there is one, so that nothing
        // is to be skipped after it. Servers not declaring at least 20 bytes still send the 12
        // bytes and the terminator.
        int seed2Length =
            pluginDataLength >= MIN_SEED_LENGTH ? pluginDataLength - seed1.length : 13;
        if (seed2Length > reader.readableBytes()) {
          throw new IllegalArgumentException(
              "malformed initial handshake packet: declared seed of "
                  + seed2Length
                  + " bytes, "
                  + reader.readableBytes()
                  + " remaining in packet");
        }
        seed2 = new byte[seed2Length];
        reader.readBytes(seed2);
        if (seed2Length == 13 && seed2[12] == 0) {
          // 20 bytes scramble : the terminator is not part of the seed
          seed2 = Arrays.copyOf(seed2, 12);
        }
      } else {
        seed2 = reader.readBytesNullEnd();
        reader.skip();
      }
      seed = new byte[seed1.length + seed2.length];
      System.arraycopy(seed1, 0, seed, 0, seed1.length);
      System.arraycopy(seed2, 0, seed, seed1.length, seed2.length);
    } else {
      seed = seed1;
    }
    // every supported server sends a 20 bytes seed (8 + 12) : a shorter one would weaken the
    // authentication challenge, so it is refused rather than used
    if (seed.length < MIN_SEED_LENGTH) {
      throw new IllegalArgumentException(
          "malformed initial handshake packet: seed of "
              + seed.length
              + " bytes, at least "
              + MIN_SEED_LENGTH
              + " expected");
    }

    /*
     * check for MariaDB 10.x replication hack , remove fake prefix if needed
     *  (see comments about MARIADB_RPL_HACK_PREFIX)
     */
    boolean serverMariaDb;
    if (serverVersion.startsWith(MARIADB_RPL_HACK_PREFIX)) {
      serverMariaDb = true;
      serverVersion = serverVersion.substring(MARIADB_RPL_HACK_PREFIX.length());
    } else {
      serverMariaDb = serverVersion.contains("MariaDB");
    }

    // since MariaDB 10.2
    long serverCapabilities;
    if ((serverCapabilities4FirstBytes & Capabilities.CLIENT_MYSQL) == 0) {
      serverCapabilities =
          (serverCapabilities4FirstBytes & 0xffffffffL) + (mariaDbAdditionalCapacities << 32);
      serverMariaDb = true;
    } else {
      serverCapabilities = serverCapabilities4FirstBytes & 0xffffffffL;
    }

    String authenticationPluginType = null;
    if ((serverCapabilities4FirstBytes & Capabilities.PLUGIN_AUTH) != 0) {
      authenticationPluginType = reader.readStringNullEnd();
    }

    return new InitialHandshakePacket(
        serverVersion,
        threadId,
        seed,
        serverCapabilities,
        defaultCollation,
        serverStatus,
        serverMariaDb,
        authenticationPluginType);
  }

  /**
   * Server Version object
   *
   * @return server version
   */
  public ServerVersion getVersion() {
    return version;
  }

  /**
   * Server thread id
   *
   * @return thread id
   */
  public long getThreadId() {
    return threadId;
  }

  /**
   * Authentication data of the plugin the server proposes: the 20 bytes scramble for
   * mysql_native_password, a 32 bytes nonce for parsec or ed25519.
   *
   * @return seed
   */
  public byte[] getSeed() {
    return seed;
  }

  /**
   * Connection scramble: the first 20 bytes of the seed, whatever the plugin the server proposes.
   * This is what the server keeps as the session scramble, used by mysql_native_password and to
   * validate a self-signed certificate.
   *
   * @return 20 bytes scramble
   */
  public byte[] getScramble() {
    return seed.length > MIN_SEED_LENGTH ? Arrays.copyOf(seed, MIN_SEED_LENGTH) : seed;
  }

  /**
   * Server capabilities
   *
   * @return server capabilities
   */
  public long getCapabilities() {
    return capabilities;
  }

  /**
   * Server default collation
   *
   * @return server default collation
   */
  public short getDefaultCollation() {
    return defaultCollation;
  }

  /**
   * Server status flags
   *
   * @return server status
   */
  public short getServerStatus() {
    return serverStatus;
  }

  /**
   * return authentication plugin type
   *
   * @return authentication plugin type
   */
  public String getAuthenticationPluginType() {
    return authenticationPluginType;
  }
}
