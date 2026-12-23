// SPDX-License-Identifier: LGPL-2.1-or-later
// Copyright (c) 2012-2014 Monty Program Ab
// Copyright (c) 2015-2026 MariaDB plc
package org.mariadb.jdbc.plugin.authentication.standard;

import java.io.IOException;
import java.sql.SQLException;
import org.mariadb.jdbc.client.Context;
import org.mariadb.jdbc.client.ReadableByteBuf;
import org.mariadb.jdbc.client.socket.Reader;
import org.mariadb.jdbc.client.socket.Writer;
import org.mariadb.jdbc.message.server.ErrorPacket;
import org.mariadb.jdbc.plugin.AuthenticationPlugin;

/**
 * Answer to an authentication plugin the driver does not know, the same way MariaDB Connector/C
 * does with its dummy_fallback_auth plugin.
 *
 * <p>An account may be authenticated by any plugin of a list (<code>
 * IDENTIFIED VIA parsec OR mysql_native_password</code>), and the server proposes in its initial
 * handshake the plugin it expects accounts to use: not knowing one of those plugins must not fail
 * the connection. An empty packet is answered: the server then fails that authentication method,
 * and requests the next one with an authentication switch.
 *
 * <p>The number of empty packets is limited for the whole connection: the authentication fails once
 * that limit is reached, or when the server has no other method to request.
 *
 * <p>This plugin has no factory registered as a service: it can only be the answer of the driver,
 * never a plugin a server requests by its name.
 */
public class DummyFallbackPlugin implements AuthenticationPlugin {

  /** plugin name, as sent in the handshake response */
  public static final String TYPE = "dummy_fallback_auth";

  /** maximum number of empty packets answered during the authentication of a connection */
  public static final int MAX_ROUND_TRIPS = 10;

  private String requestedType;
  private int roundTrips;

  /**
   * Indicate the plugin the driver does not know, and that the server requests.
   *
   * @param requestedType plugin type requested by the server
   */
  public void request(String requestedType) {
    this.requestedType = requestedType;
  }

  /**
   * Answer in the handshake response, when the server proposes in its initial handshake a plugin
   * the driver does not know: no authentication data, that is the first of the empty packets.
   *
   * @param context connection context
   * @return empty authentication data
   */
  @Override
  public byte[] handshakeResponse(Context context) {
    roundTrips++;
    return new byte[0];
  }

  /**
   * Server answered to the handshake response with data of the plugin the driver does not know.
   *
   * @param buf plugin data
   * @param out out stream
   * @param in in stream
   * @param context connection context
   * @return authentication switch request, or OK packet
   * @throws IOException if socket error
   * @throws SQLException if the server has no other authentication method to request
   */
  @Override
  public ReadableByteBuf processHandshakeData(
      ReadableByteBuf buf, Writer out, Reader in, Context context)
      throws IOException, SQLException {
    return process(out, in, context, false);
  }

  /**
   * Answer empty packets, until the server requests another plugin, or ends the authentication.
   *
   * @param out out stream
   * @param in in stream
   * @param context connection context
   * @param sslFingerPrintValidation true if SSL certificate fingerprint validation is enabled
   * @return authentication switch request, or OK packet
   * @throws IOException if socket error
   * @throws SQLException if the server has no other authentication method to request
   */
  @Override
  public ReadableByteBuf process(
      Writer out, Reader in, Context context, boolean sslFingerPrintValidation)
      throws IOException, SQLException {
    SQLException serverError = null;
    while (roundTrips < MAX_ROUND_TRIPS) {
      roundTrips++;
      out.writeEmptyPacket();

      ReadableByteBuf buf = in.readReusablePacket();
      int header = buf.getByte() & 0xFF;
      // OK or authentication switch: not for this plugin. Plugin data never begins with one of
      // those, the server escaping them with a 0x01 byte.
      if (header == 0x00 || header == 0xFE) return buf;
      if (header == 0xFF) {
        ErrorPacket errorPacket = new ErrorPacket(buf, context);
        serverError =
            new SQLException(
                errorPacket.getMessage(), errorPacket.getSqlState(), errorPacket.getErrorCode());
        break;
      }
      // data of the plugin the driver does not know: answer an empty packet again
    }
    throw new SQLException(
        "Client does not support authentication protocol requested by server. "
            + "plugin type was = '"
            + requestedType
            + "'",
        "08004",
        1251,
        serverError);
  }
}
