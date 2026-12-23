// SPDX-License-Identifier: LGPL-2.1-or-later
package cn.pingkai.pkdb.jdbc;

import java.sql.DriverManager;
import java.sql.SQLException;

/** PKDB JDBC driver entry point. */
public final class Driver extends org.mariadb.jdbc.NonRegisteringDriver {

  static {
    try {
      DriverManager.registerDriver(new Driver());
    } catch (SQLException e) {
      // DriverManager registration is best effort, as in the upstream entry point.
    }
  }
}
