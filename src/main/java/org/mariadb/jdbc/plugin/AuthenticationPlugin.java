// SPDX-License-Identifier: LGPL-2.1-or-later
// Copyright (c) 2012-2014 Monty Program Ab
// Copyright (c) 2015-2026 MariaDB plc
package org.mariadb.jdbc.plugin;

import java.io.IOException;
import java.sql.SQLException;
import org.mariadb.jdbc.client.Context;
import org.mariadb.jdbc.client.ReadableByteBuf;
import org.mariadb.jdbc.client.socket.Reader;
import org.mariadb.jdbc.client.socket.Writer;

/** Authentication plugin descriptor */
public interface AuthenticationPlugin {

  /**
   * Process plugin authentication.
   *
   * @param encoder out stream
   * @param decoder in stream
   * @param context connection context
   * @param sslFingerPrintValidation true if SSL certificate fingerprint validation is enabled
   * @return response packet
   * @throws IOException if socket error
   * @throws SQLException if plugin exception
   */
  ReadableByteBuf process(
      Writer encoder, Reader decoder, Context context, boolean sslFingerPrintValidation)
      throws IOException, SQLException;

  /**
   * Authentication data to send in the handshake response, when the server proposes this plugin in
   * its initial handshake. Answering there, in place of answering with mysql_native_password, saves
   * the round-trip of an authentication switch.
   *
   * @param context connection context
   * @return authentication data, that may be empty, or null when this plugin only answers an
   *     authentication switch request
   * @throws SQLException if plugin exception
   */
  default byte[] handshakeResponse(Context context) throws SQLException {
    return null;
  }

  /**
   * Continue an authentication begun in the handshake response, when the server answers to it with
   * plugin data, in place of an OK packet, an error packet or an authentication switch request.
   *
   * @param buf plugin data sent by the server
   * @param encoder out stream
   * @param decoder in stream
   * @param context connection context
   * @return response packet
   * @throws IOException if socket error
   * @throws SQLException if plugin exception
   */
  default ReadableByteBuf processHandshakeData(
      ReadableByteBuf buf, Writer encoder, Reader decoder, Context context)
      throws IOException, SQLException {
    throw new SQLException(
        "unexpected data during authentication (header=" + buf.getUnsignedByte() + ")", "08000");
  }

  /**
   * Can plugins are MitM-proof, permitting returning HASH
   *
   * @return true if permitted
   */
  default boolean isMitMProof() {
    return false;
  }

  /**
   * Return Hash
   *
   * @param credential credential
   * @return hash
   */
  default byte[] hash(Credential credential) {
    return null;
  }
}
