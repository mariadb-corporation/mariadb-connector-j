// SPDX-License-Identifier: LGPL-2.1-or-later
// Copyright (c) 2012-2014 Monty Program Ab
// Copyright (c) 2015-2026 MariaDB plc
package org.mariadb.jdbc.unit.client;

import static org.junit.jupiter.api.Assertions.*;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.sql.SQLDataException;
import org.junit.jupiter.api.Test;
import org.mariadb.jdbc.client.ColumnDecoder;
import org.mariadb.jdbc.client.DataType;
import org.mariadb.jdbc.client.ReadableByteBuf;
import org.mariadb.jdbc.client.util.MutableInt;
import org.mariadb.jdbc.plugin.codec.BigDecimalCodec;
import org.mariadb.jdbc.plugin.codec.BigIntegerCodec;
import org.mariadb.jdbc.util.constants.ColumnFlags;

/**
 * The 1024-character cap from CONJ-1315 ({@link BigIntegerCodec#parseBigInteger(String)}) must also
 * apply to integer-typed text columns, not only to VARCHAR/TEXT columns: a server can declare a
 * BIGINT UNSIGNED column and still send an arbitrarily long digit string in a text row.
 */
public class UnsignedBigIntCapTest {

  private static ColumnDecoder unsignedBigInt() {
    return ColumnDecoder.create("db", "col", DataType.BIGINT, ColumnFlags.UNSIGNED);
  }

  private static ReadableByteBuf buf(String value) {
    byte[] bytes = value.getBytes(StandardCharsets.US_ASCII);
    return new ReadableByteBuf(bytes, bytes.length);
  }

  @Test
  public void getDefaultTextAtCapAccepted() throws SQLDataException {
    String value = "9".repeat(BigDecimalCodec.MAX_BIG_DECIMAL_STRING_LENGTH);
    Object parsed =
        unsignedBigInt().getDefaultText(buf(value), new MutableInt(value.length()), null);
    assertEquals(value, parsed.toString());
  }

  @Test
  public void getDefaultTextOverCapRejected() {
    String value = "9".repeat(BigDecimalCodec.MAX_BIG_DECIMAL_STRING_LENGTH + 1);
    SQLDataException thrown =
        assertThrows(
            SQLDataException.class,
            () ->
                unsignedBigInt().getDefaultText(buf(value), new MutableInt(value.length()), null));
    assertTrue(thrown.getMessage().contains("exceeds"));
  }

  @Test
  public void getDefaultTextAttackPayloadRejectedQuickly() {
    String value = "9".repeat(100_000);
    SQLDataException thrown =
        assertThrows(
            SQLDataException.class,
            () ->
                unsignedBigInt().getDefaultText(buf(value), new MutableInt(value.length()), null));
    // Message carries the input length, as produced by the capped helper.
    assertTrue(thrown.getMessage().contains("100000"));
  }

  @Test
  public void decodeLongTextNormalAndOverflowUnchanged() throws SQLDataException {
    String maxLong = "9223372036854775807";
    assertEquals(
        Long.MAX_VALUE,
        unsignedBigInt().decodeLongText(buf(maxLong), new MutableInt(maxLong.length())));
    String maxUnsigned = "18446744073709551615";
    assertThrows(
        SQLDataException.class,
        () ->
            unsignedBigInt()
                .decodeLongText(buf(maxUnsigned), new MutableInt(maxUnsigned.length())));
  }

  @Test
  public void decodeLongTextOverCapRejected() {
    String value = "9".repeat(BigDecimalCodec.MAX_BIG_DECIMAL_STRING_LENGTH + 1);
    SQLDataException thrown =
        assertThrows(
            SQLDataException.class,
            () -> unsignedBigInt().decodeLongText(buf(value), new MutableInt(value.length())));
    assertTrue(thrown.getMessage().contains("exceeds"));
  }

  @Test
  public void codecDecodeTextBigIntOverCapRejected() {
    String value = "9".repeat(BigDecimalCodec.MAX_BIG_DECIMAL_STRING_LENGTH + 1);
    SQLDataException thrown =
        assertThrows(
            SQLDataException.class,
            () ->
                BigIntegerCodec.INSTANCE.decodeText(
                    buf(value), new MutableInt(value.length()), unsignedBigInt(), null, null));
    assertTrue(thrown.getMessage().contains("exceeds"));
  }

  @Test
  public void codecDecodeTextBigIntNormalUnchanged() throws SQLDataException {
    String value = "18446744073709551615";
    assertEquals(
        new BigInteger(value),
        BigIntegerCodec.INSTANCE.decodeText(
            buf(value), new MutableInt(value.length()), unsignedBigInt(), null, null));
  }

  @Test
  public void getDefaultTextLeadingZerosWithinCapAccepted() throws SQLDataException {
    String value = "0".repeat(BigDecimalCodec.MAX_BIG_DECIMAL_STRING_LENGTH - 1) + "1";
    Object parsed =
        unsignedBigInt().getDefaultText(buf(value), new MutableInt(value.length()), null);
    assertEquals(BigInteger.ONE, parsed);
  }

  @Test
  public void getDefaultTextLeadingZerosOverCapRejected() {
    String value = "0".repeat(2000) + "1";
    assertThrows(
        SQLDataException.class,
        () -> unsignedBigInt().getDefaultText(buf(value), new MutableInt(value.length()), null));
  }
}
