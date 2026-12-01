// SPDX-License-Identifier: LGPL-2.1-or-later
// Copyright (c) 2012-2014 Monty Program Ab
// Copyright (c) 2015-2026 MariaDB Corporation Ab
package org.mariadb.jdbc.unit.client.result;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.sql.SQLException;
import org.junit.jupiter.api.Test;
import org.mariadb.jdbc.client.ColumnDecoder;
import org.mariadb.jdbc.client.DataType;
import org.mariadb.jdbc.client.impl.StandardReadableByteBuf;
import org.mariadb.jdbc.client.result.rowdecoder.BinaryRowDecoder;
import org.mariadb.jdbc.client.result.rowdecoder.TextRowDecoder;
import org.mariadb.jdbc.client.util.MutableInt;

public class RowDecoderLengthTest {

  private static final ColumnDecoder[] META = {ColumnDecoder.create("col", DataType.VARCHAR, 0)};

  @Test
  public void textOversizeLengthEncodedFieldRejected() {
    // a 0xFE length-encoded field whose low 32 bits are 0xFFFFFFFF used to narrow to -1
    // (NULL_LENGTH), silently turning a non-null value into SQL NULL
    byte[] row = {(byte) 254, -1, -1, -1, -1, 0, 0, 0, 0};
    StandardReadableByteBuf buf = new StandardReadableByteBuf(row, row.length);
    assertThrows(
        SQLException.class,
        () -> new TextRowDecoder().setPosition(0, new MutableInt(), 1, buf, new byte[0], META));
  }

  @Test
  public void textValidLengthEncodedFieldReturned() throws SQLException {
    // 0xFE + 8-byte length 100, followed by the 100 bytes it declares
    byte[] row = new byte[9 + 100];
    row[0] = (byte) 254;
    row[1] = 100;
    StandardReadableByteBuf buf = new StandardReadableByteBuf(row, row.length);
    assertEquals(
        100, new TextRowDecoder().setPosition(0, new MutableInt(), 1, buf, new byte[0], META));
  }

  @Test
  public void binaryOversizeLengthEncodedFieldRejected() {
    // header + null-bitmap(1 byte, field not null) + 0xFE + 8-byte length
    byte[] row = {0, 0, (byte) 254, -1, -1, -1, -1, 0, 0, 0, 0};
    StandardReadableByteBuf buf = new StandardReadableByteBuf(row, row.length);
    assertThrows(
        SQLException.class,
        () -> new BinaryRowDecoder().setPosition(0, new MutableInt(), 1, buf, new byte[1], META));
  }

  @Test
  public void binaryValidLengthEncodedFieldReturned() throws SQLException {
    // header + null-bitmap + 0xFE + 8-byte length 100, followed by the 100 bytes it declares
    byte[] row = new byte[2 + 9 + 100];
    row[2] = (byte) 254;
    row[3] = 100;
    StandardReadableByteBuf buf = new StandardReadableByteBuf(row, row.length);
    assertEquals(
        100, new BinaryRowDecoder().setPosition(0, new MutableInt(), 1, buf, new byte[1], META));
  }

  @Test
  public void textLengthExceedingRowPacketRejected() {
    // 0xFE + 0x7FFFFFFF fits an int but not the packet: column decoders would allocate 2 GB
    byte[] row = {(byte) 254, -1, -1, -1, 127, 0, 0, 0, 0, 1, 2};
    StandardReadableByteBuf buf = new StandardReadableByteBuf(row, row.length);
    assertThrows(
        SQLException.class,
        () -> new TextRowDecoder().setPosition(0, new MutableInt(), 1, buf, new byte[0], META));

    // 1-byte form: declares 5 bytes, only 2 present
    byte[] shortRow = {5, 'a', 'b'};
    StandardReadableByteBuf buf2 = new StandardReadableByteBuf(shortRow, shortRow.length);
    assertThrows(
        SQLException.class,
        () -> new TextRowDecoder().setPosition(0, new MutableInt(), 1, buf2, new byte[0], META));

    // exact fit is accepted
    byte[] exact = {2, 'a', 'b'};
    StandardReadableByteBuf buf3 = new StandardReadableByteBuf(exact, exact.length);
    assertDoesNotThrow(
        () -> new TextRowDecoder().setPosition(0, new MutableInt(), 1, buf3, new byte[0], META));
  }

  private static final ColumnDecoder[] META2 = {
    ColumnDecoder.create("c1", DataType.VARCHAR, 0), ColumnDecoder.create("c2", DataType.VARCHAR, 0)
  };

  // first field of a two-column row, followed by a valid second field (1, 'x'): the declared
  // length of the first field doesn't fit in the row
  private static final byte[][] MALFORMED_SKIPPED_FIELDS = {
    // 8-byte form, 0xFFFFFFFC: "4 + length" used to wrap to 0, second field read as empty
    {(byte) 254, -4, -1, -1, -1, 0, 0, 0, 0},
    // 8-byte form, 0xFFFFFFF0: used to move the position backward
    {(byte) 254, -16, -1, -1, -1, 0, 0, 0, 0},
    // 8-byte form, 0x7FFFFFFC: "4 + length" used to wrap to a negative int
    {(byte) 254, -4, -1, -1, 127, 0, 0, 0, 0},
    // 8-byte form, 2^32: high bytes used to be ignored
    {(byte) 254, 0, 0, 0, 0, 1, 0, 0, 0},
    // 8-byte form, high bit set
    {(byte) 254, 0, 0, 0, 0, 0, 0, 0, -128},
    // 8-byte form fitting an int, 3-byte, 2-byte and 1-byte forms: beyond the row
    {(byte) 254, 16, 0, 0, 0, 0, 0, 0, 0},
    {(byte) 253, -1, -1, -1},
    {(byte) 252, -1, -1},
    {(byte) 200}
  };

  private static byte[] twoFieldRow(int headerLength, byte[] firstField) {
    byte[] row = new byte[headerLength + firstField.length + 2];
    System.arraycopy(firstField, 0, row, headerLength, firstField.length);
    row[row.length - 2] = 1;
    row[row.length - 1] = 'x';
    return row;
  }

  @Test
  public void textSkippedFieldLengthExceedingRowPacketRejected() throws SQLException {
    for (byte[] firstField : MALFORMED_SKIPPED_FIELDS) {
      byte[] row = twoFieldRow(0, firstField);
      StandardReadableByteBuf buf = new StandardReadableByteBuf(row, row.length);
      assertThrows(
          SQLException.class,
          () ->
              new TextRowDecoder().setPosition(1, new MutableInt(-1), 2, buf, new byte[0], META2));
    }

    // valid skipped fields, in each encoding
    for (byte[] firstField :
        new byte[][] {
          {1, 'a'},
          {(byte) 251},
          {(byte) 252, 1, 0, 'a'},
          {(byte) 253, 1, 0, 0, 'a'},
          {(byte) 254, 1, 0, 0, 0, 0, 0, 0, 0, 'a'}
        }) {
      byte[] row = twoFieldRow(0, firstField);
      StandardReadableByteBuf buf = new StandardReadableByteBuf(row, row.length);
      assertEquals(
          1, new TextRowDecoder().setPosition(1, new MutableInt(-1), 2, buf, new byte[0], META2));
      assertEquals(row.length - 1, buf.pos());
    }
  }

  @Test
  public void binarySkippedFieldLengthExceedingRowPacketRejected() throws SQLException {
    for (byte[] firstField : MALFORMED_SKIPPED_FIELDS) {
      // header + null-bitmap(1 byte, no null field)
      byte[] row = twoFieldRow(2, firstField);
      StandardReadableByteBuf buf = new StandardReadableByteBuf(row, row.length);
      assertThrows(
          SQLException.class,
          () ->
              new BinaryRowDecoder()
                  .setPosition(1, new MutableInt(-1), 2, buf, new byte[1], META2));
    }

    // valid skipped fields, in each encoding
    for (byte[] firstField :
        new byte[][] {
          {1, 'a'},
          {(byte) 252, 1, 0, 'a'},
          {(byte) 253, 1, 0, 0, 'a'},
          {(byte) 254, 1, 0, 0, 0, 0, 0, 0, 0, 'a'}
        }) {
      byte[] row = twoFieldRow(2, firstField);
      StandardReadableByteBuf buf = new StandardReadableByteBuf(row, row.length);
      assertEquals(
          1, new BinaryRowDecoder().setPosition(1, new MutableInt(-1), 2, buf, new byte[1], META2));
      assertEquals(row.length - 1, buf.pos());
    }
  }

  @Test
  public void binaryLengthExceedingRowPacketRejected() {
    byte[] row = {0, 0, (byte) 254, -1, -1, -1, 127, 0, 0, 0, 0, 1, 2};
    StandardReadableByteBuf buf = new StandardReadableByteBuf(row, row.length);
    assertThrows(
        SQLException.class,
        () -> new BinaryRowDecoder().setPosition(0, new MutableInt(), 1, buf, new byte[1], META));

    byte[] shortRow = {0, 0, 5, 'a', 'b'};
    StandardReadableByteBuf buf2 = new StandardReadableByteBuf(shortRow, shortRow.length);
    assertThrows(
        SQLException.class,
        () -> new BinaryRowDecoder().setPosition(0, new MutableInt(), 1, buf2, new byte[1], META));

    // fixed-size type truncated: BIGINT needs 8 bytes, row has 3
    ColumnDecoder[] bigint = {ColumnDecoder.create("col", DataType.BIGINT, 0)};
    byte[] truncated = {0, 0, 1, 2, 3};
    StandardReadableByteBuf buf3 = new StandardReadableByteBuf(truncated, truncated.length);
    assertThrows(
        SQLException.class,
        () ->
            new BinaryRowDecoder().setPosition(0, new MutableInt(), 1, buf3, new byte[1], bigint));
  }

  private static final ColumnDecoder[] META3 = {
    ColumnDecoder.create("c1", DataType.VARCHAR, 0),
    ColumnDecoder.create("c2", DataType.VARCHAR, 0),
    ColumnDecoder.create("c3", DataType.VARCHAR, 0)
  };

  // rows holding fewer bytes than their three columns need: data ends after the first field, or
  // in the middle of the length prefix of the second one, in each multi-byte encoding
  private static final byte[][] TRUNCATED_AFTER_FIRST_FIELD = {
    {1, 'a'},
    {1, 'a', (byte) 252, 1},
    {1, 'a', (byte) 253, 1, 0},
    {1, 'a', (byte) 254, 1, 0, 0, 0, 0, 0, 0}
  };

  private static byte[] withHeader(int headerLength, byte[] fields) {
    byte[] row = new byte[headerLength + fields.length];
    System.arraycopy(fields, 0, row, headerLength, fields.length);
    return row;
  }

  @Test
  public void textTruncatedRowRejected() throws SQLException {
    // no field at all
    StandardReadableByteBuf empty = new StandardReadableByteBuf(new byte[0], 0);
    assertThrows(
        SQLException.class,
        () ->
            new TextRowDecoder().setPosition(0, new MutableInt(-1), 3, empty, new byte[0], META3));

    for (byte[] row : TRUNCATED_AFTER_FIRST_FIELD) {
      // index 1: the asked field is the truncated one, index 2: it is a skipped one
      for (int index = 1; index <= 2; index++) {
        final int idx = index;
        StandardReadableByteBuf buf = new StandardReadableByteBuf(row, row.length);
        assertThrows(
            SQLException.class,
            () ->
                new TextRowDecoder()
                    .setPosition(idx, new MutableInt(-1), 3, buf, new byte[0], META3));
      }
      // the first field is complete, and remains readable
      StandardReadableByteBuf buf = new StandardReadableByteBuf(row, row.length);
      assertEquals(
          1, new TextRowDecoder().setPosition(0, new MutableInt(-1), 3, buf, new byte[0], META3));
    }
  }

  @Test
  public void binaryTruncatedRowRejected() throws SQLException {
    // row ending before or in the null-bitmap
    for (byte[] row : new byte[][] {{}, {0}}) {
      StandardReadableByteBuf buf = new StandardReadableByteBuf(row, row.length);
      assertThrows(
          SQLException.class,
          () ->
              new BinaryRowDecoder()
                  .setPosition(0, new MutableInt(-1), 3, buf, new byte[1], META3));
    }

    for (byte[] fields : TRUNCATED_AFTER_FIRST_FIELD) {
      // header + null-bitmap(1 byte, no null field)
      byte[] row = withHeader(2, fields);
      for (int index = 1; index <= 2; index++) {
        final int idx = index;
        StandardReadableByteBuf buf = new StandardReadableByteBuf(row, row.length);
        assertThrows(
            SQLException.class,
            () ->
                new BinaryRowDecoder()
                    .setPosition(idx, new MutableInt(-1), 3, buf, new byte[1], META3));
      }
      StandardReadableByteBuf buf = new StandardReadableByteBuf(row, row.length);
      assertEquals(
          1, new BinaryRowDecoder().setPosition(0, new MutableInt(-1), 3, buf, new byte[1], META3));
    }

    // skipped fixed-size field truncated: BIGINT needs 8 bytes, row has 3
    ColumnDecoder[] bigintThenVarchar = {
      ColumnDecoder.create("c1", DataType.BIGINT, 0),
      ColumnDecoder.create("c2", DataType.VARCHAR, 0)
    };
    byte[] truncated = {0, 0, 1, 2, 3};
    StandardReadableByteBuf buf = new StandardReadableByteBuf(truncated, truncated.length);
    assertThrows(
        SQLException.class,
        () ->
            new BinaryRowDecoder()
                .setPosition(1, new MutableInt(-1), 2, buf, new byte[1], bigintThenVarchar));
  }
}
