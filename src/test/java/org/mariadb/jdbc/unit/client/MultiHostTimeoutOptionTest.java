// SPDX-License-Identifier: LGPL-2.1-or-later
// Copyright (c) 2012-2014 Monty Program Ab
// Copyright (c) 2015-2026 MariaDB plc
package org.mariadb.jdbc.unit.client;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.SocketTimeoutException;
import java.sql.DriverManager;
import java.sql.SQLException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Timeout options read by the multi-host clients, not by Configuration (CONJ-1407) */
public class MultiHostTimeoutOptionTest {

  @ParameterizedTest
  @ValueSource(strings = {"sequential", "loadbalance", "replication"})
  public void invalidDeniedListTimeout(String haMode) throws IOException {
    assertRejectedWithoutConnecting(haMode, "deniedListTimeout");
  }

  @Test
  public void invalidWaitReconnectTimeout() throws IOException {
    assertRejectedWithoutConnecting("replication", "waitReconnectTimeout");
  }

  private static void assertRejectedWithoutConnecting(String haMode, String option)
      throws IOException {
    try (ServerSocket server = new ServerSocket(0, 5, InetAddress.getLoopbackAddress())) {
      String host = "127.0.0.1:" + server.getLocalPort();
      String url =
          String.format(
              "jdbc:mariadb:%s://%s,%s/db?connectTimeout=500&socketTimeout=500"
                  + "&retriesAllDown=1&%s=60s",
              haMode, host, host, option);

      SQLException e = assertThrows(SQLException.class, () -> DriverManager.getConnection(url));
      assertEquals(
          "error parsing url: Optional parameter " + option + " must be Integer, was '60s'",
          e.getMessage());

      server.setSoTimeout(100);
      assertThrows(SocketTimeoutException.class, server::accept);
    }
  }
}
