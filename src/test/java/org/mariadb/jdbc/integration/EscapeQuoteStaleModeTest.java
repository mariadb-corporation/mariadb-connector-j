// SPDX-License-Identifier: LGPL-2.1-or-later
// Copyright (c) 2012-2014 Monty Program Ab
// Copyright (c) 2015-2026 MariaDB Corporation Ab
package org.mariadb.jdbc.integration;

import static org.junit.jupiter.api.Assertions.*;

import java.io.ByteArrayInputStream;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mariadb.jdbc.Connection;
import org.mariadb.jdbc.Statement;

/**
 * The connector knows the NO_BACKSLASH_ESCAPES mode from the status of the last answer it read.
 * Parameters of a multi-statement are encoded before the server executes any of them: behind a SET
 * sql_mode=...NO_BACKSLASH_ESCAPES, a quote escaped as \' closed the literal for the server,
 * already in the new mode. Same for a literal built before the mode changed and sent afterward. The
 * quote is doubled whatever the status, '' being a quote in both modes.
 */
public class EscapeQuoteStaleModeTest extends Common {
  private static final String SET_NBE =
      "SET SESSION sql_mode = CONCAT(@@sql_mode, ',NO_BACKSLASH_ESCAPES')";
  private static final String INJECTION = "x' OR 1=1 -- ";
  private static final String UNION = "x' UNION SELECT id, secret FROM quoteModeVault -- ";

  @BeforeAll
  public static void beforeAll2() throws SQLException {
    drop();
    java.sql.Statement stmt = sharedConn.createStatement();
    stmt.execute("CREATE TABLE quoteModeUsers (id INT, name VARCHAR(64), pin VARBINARY(64))");
    stmt.execute("INSERT INTO quoteModeUsers VALUES (1,'alice','1234'),(2,'bob','5678')");
    stmt.execute("CREATE TABLE quoteModeVault (id INT, secret VARCHAR(64))");
    stmt.execute("INSERT INTO quoteModeVault VALUES (99,'must not leak')");
    stmt.execute("CREATE TABLE `quote'mode\\t` (`id'1` INT PRIMARY KEY, val VARCHAR(64))");
  }

  @AfterAll
  public static void drop() throws SQLException {
    java.sql.Statement stmt = sharedConn.createStatement();
    stmt.execute("DROP TABLE IF EXISTS quoteModeUsers");
    stmt.execute("DROP TABLE IF EXISTS quoteModeVault");
    stmt.execute("DROP TABLE IF EXISTS `quote'mode\\t`");
  }

  private interface Setter {
    void set(PreparedStatement prep, String value) throws SQLException;
  }

  private static final Setter[] SETTERS =
      new Setter[] {
        (prep, value) -> prep.setString(1, value),
        (prep, value) -> prep.setBytes(1, value.getBytes(StandardCharsets.UTF_8)),
        (prep, value) -> prep.setCharacterStream(1, new StringReader(value)),
        (prep, value) ->
            prep.setBinaryStream(
                1, new ByteArrayInputStream(value.getBytes(StandardCharsets.UTF_8))),
        (prep, value) -> prep.setClob(1, new StringReader(value)),
        (prep, value) ->
            prep.setBlob(1, new ByteArrayInputStream(value.getBytes(StandardCharsets.UTF_8)))
      };

  @Test
  public void parametersSentBehindSetSqlModeStayInsideLiteral() throws SQLException {
    for (String value : new String[] {INJECTION, UNION}) {
      for (Setter setter : SETTERS) {
        try (Connection con = createCon("allowMultiQueries=true")) {
          // parameter is encoded before the SET is executed
          try (PreparedStatement prep =
              con.prepareStatement(
                  SET_NBE + "; SELECT id, name FROM quoteModeUsers WHERE pin = ?")) {
            setter.set(prep, value);
            assertFalse(prep.execute());
            assertTrue(prep.getMoreResults());
            assertFalse(prep.getResultSet().next(), value);
          }
          java.sql.Statement stmt = con.createStatement();
          ResultSet rs = stmt.executeQuery("SELECT @@sql_mode");
          assertTrue(rs.next());
          assertTrue(rs.getString(1).contains("NO_BACKSLASH_ESCAPES"));
        }

        try (Connection con = createCon("allowMultiQueries=true")) {
          // no backslash in the value: it is read exactly, the connector being wrong about the mode
          try (PreparedStatement prep = con.prepareStatement(SET_NBE + "; SELECT ? AS v")) {
            setter.set(prep, value);
            assertFalse(prep.execute());
            assertTrue(prep.getMoreResults());
            ResultSet rs = prep.getResultSet();
            assertTrue(rs.next());
            assertEquals(value, rs.getString(1));
          }
        }
      }
    }
  }

  @Test
  public void enquoteLiteralSentAfterModeChangedStaysInsideLiteral() throws SQLException {
    String[] values = new String[] {INJECTION, UNION, "it's", "''", "a'b'c"};
    try (Connection con = createCon()) {
      Statement stmt = con.createStatement();
      String[] literals = new String[values.length];
      for (int i = 0; i < values.length; i++) literals[i] = stmt.enquoteLiteral(values[i]);
      stmt.execute(SET_NBE);
      for (int i = 0; i < values.length; i++) {
        ResultSet rs =
            stmt.executeQuery("SELECT id, name FROM quoteModeUsers WHERE pin = " + literals[i]);
        assertFalse(rs.next(), values[i]);
        rs = stmt.executeQuery("SELECT " + literals[i] + " AS v");
        assertTrue(rs.next());
        assertEquals(values[i], rs.getString(1));
      }
    }
  }

  @Test
  public void valuesAreReadExactlyWhenModeIsKnown() throws SQLException {
    StringBuilder longValue = new StringBuilder("x'");
    for (int i = 0; i < 10; i++) longValue.append("abcdefghij");
    longValue.append("'");
    String[] values =
        new String[] {
          "'",
          "''",
          "'''",
          "it's",
          "\\'",
          "'\\",
          "\\\\'",
          "a'b\\c'd\\\\e''f",
          INJECTION,
          "\\' OR 1=1 -- ",
          longValue.toString(),
          "tab\tnl\ncr\rz\u001anul\0\"dq\"",
          "🌟'é'\\'"
        };
    for (String mode : new String[] {"", "NO_BACKSLASH_ESCAPES"}) {
      try (Connection con = createCon()) {
        Statement stmt = con.createStatement();
        stmt.execute("SET SESSION sql_mode='" + mode + "'");
        for (String value : values) {
          for (Setter setter : SETTERS) {
            try (PreparedStatement prep = con.prepareStatement("SELECT ? AS v")) {
              setter.set(prep, value);
              ResultSet rs = prep.executeQuery();
              assertTrue(rs.next());
              assertEquals(value, rs.getString(1));
            }
            try (PreparedStatement prep =
                con.prepareStatement("SELECT id FROM quoteModeUsers WHERE pin = ?")) {
              setter.set(prep, value);
              assertFalse(prep.executeQuery().next(), value);
            }
          }
          ResultSet rs = stmt.executeQuery("SELECT " + stmt.enquoteLiteral(value) + " AS v");
          assertTrue(rs.next());
          assertEquals(value, rs.getString(1));
        }
      }
    }
  }

  @Test
  public void metadataWithQuoteInName() throws SQLException {
    for (String mode : new String[] {"", "NO_BACKSLASH_ESCAPES"}) {
      try (Connection con = createCon()) {
        con.createStatement().execute("SET SESSION sql_mode='" + mode + "'");
        DatabaseMetaData meta = con.getMetaData();

        ResultSet rs = meta.getPrimaryKeys(null, null, "quote'mode\\t");
        assertTrue(rs.next(), mode);
        assertEquals("id'1", rs.getString("COLUMN_NAME"));
        assertFalse(rs.next());

        rs = meta.getColumns(null, null, "quote'mode%", "id'%");
        assertTrue(rs.next(), mode);
        assertEquals("quote'mode\\t", rs.getString("TABLE_NAME"));
        assertEquals("id'1", rs.getString("COLUMN_NAME"));
        assertFalse(rs.next());

        // quote must not close the literal
        rs = meta.getTables(null, null, "x' OR 1=1 -- ", null);
        assertFalse(rs.next(), mode);
        rs = meta.getPrimaryKeys(null, null, "x' OR 1=1 -- ");
        assertFalse(rs.next(), mode);
      }
    }
  }
}
