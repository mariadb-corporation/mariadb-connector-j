// SPDX-License-Identifier: LGPL-2.1-or-later
// Copyright (c) 2012-2014 Monty Program Ab
// Copyright (c) 2015-2026 MariaDB plc
package org.mariadb.jdbc.unit.client.socket;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mariadb.jdbc.client.socket.Writer;
import org.mariadb.jdbc.client.util.MutableByte;

public class PacketWriterTest {

  @Test
  public void growBuffer() throws IOException {
    Writer pw = new Writer(null, 0, 0xffffff, null, null);
    Assertions.assertEquals(4, pw.pos());
    pw.writeBytes(new byte[8190], 0, 8190);
    pw.writeAscii("abcdefghij");
    Assertions.assertEquals(8200, pw.pos() - 4);

    for (int i = 0; i < 8190; i++) {
      Assertions.assertEquals(0, pw.buf()[i + 4]);
    }
    for (int i = 0; i < 10; i++) {
      Assertions.assertEquals('a' + i, pw.buf()[i + 8194]);
    }
  }

  private static byte[] written(Writer pw) {
    return java.util.Arrays.copyOfRange(pw.buf(), 4, pw.pos());
  }

  private static String escape(String str, boolean noBackslashEscapes) {
    if (noBackslashEscapes) return str.replace("'", "''");
    return str.replace("\\", "\\\\").replace("'", "''").replace("\0", "\\\0");
  }

  @Test
  public void writeStringAllLengths() throws IOException {
    // short strings use the char loop, long ones the JDK encoder: same bytes either way
    for (String base :
        new String[] {
          "ab", "select 1", "caf\u00e9 cr\u00e8me", "\u65e5\u672c\u8a9e \ud83d\ude00 mixed"
        }) {
      for (int repeat : new int[] {1, 4, 20, 500}) {
        String str = base.repeat(repeat);
        Writer pw = new Writer(null, 0, 0xffffff, null, null);
        pw.writeString(str);
        Assertions.assertArrayEquals(
            str.getBytes(java.nio.charset.StandardCharsets.UTF_8),
            written(pw),
            str.length() + " chars");
      }
    }
  }

  @Test
  public void writeStringEscapedAllLengths() throws IOException {
    String[] bases = {
      "plain",
      "it's",
      "back\\slash",
      "dbl\"quote",
      "nul\u0000char",
      "caf\u00e9 'cr\u00e8me'",
      "\u65e5\u672c\u8a9e \ud83d\ude00 \"mixed\"",
      "no escape needed at all in this string"
    };
    for (boolean noBackslashEscapes : new boolean[] {false, true}) {
      for (String base : bases) {
        for (int repeat : new int[] {1, 3, 10, 300}) {
          String str = base.repeat(repeat);
          Writer pw = new Writer(null, 0, 0xffffff, null, null);
          pw.writeStringEscaped(str, noBackslashEscapes);
          Assertions.assertArrayEquals(
              escape(str, noBackslashEscapes).getBytes(java.nio.charset.StandardCharsets.UTF_8),
              written(pw),
              (noBackslashEscapes ? "NO_BACKSLASH_ESCAPES " : "")
                  + str.length()
                  + " chars of "
                  + base);
        }
      }
    }
  }

  private static String escapedString(String val, boolean noBackslashEscapes) throws IOException {
    Writer pw = new Writer(null, 0, 0xffffff, null, null);
    pw.writeStringEscaped(val, noBackslashEscapes);
    return new String(pw.buf(), 4, pw.pos() - 4, StandardCharsets.UTF_8);
  }

  private static String escapedBytes(String val, boolean noBackslashEscapes) throws IOException {
    Writer pw = new Writer(null, 0, 0xffffff, null, null);
    byte[] bytes = val.getBytes(StandardCharsets.UTF_8);
    pw.writeBytesEscaped(bytes, bytes.length, noBackslashEscapes);
    return new String(pw.buf(), 4, pw.pos() - 4, StandardCharsets.UTF_8);
  }

  /**
   * The quote is doubled whatever the mode : a backslash-escaped quote closes the literal when the
   * server is in NO_BACKSLASH_ESCAPES mode, and the mode known by the connector might be stale.
   */
  @Test
  public void quoteIsDoubledWhateverTheMode() throws IOException {
    // backslash escapes mode : only backslash and NUL are backslash-escaped
    Assertions.assertEquals("it''s", escapedString("it's", false));
    Assertions.assertEquals("x'' OR 1=1 -- ", escapedString("x' OR 1=1 -- ", false));
    Assertions.assertEquals("\\\\'' \" \\\0 ''''", escapedString("\\' \" \0 ''", false));
    Assertions.assertEquals("🌟''é''\\\\''", escapedString("🌟'é'\\'", false));
    Assertions.assertEquals("it''s", escapedBytes("it's", false));
    Assertions.assertEquals("\\\\'' \" \\\0 ''''", escapedBytes("\\' \" \0 ''", false));

    // NO_BACKSLASH_ESCAPES mode : the quote is the only character escaped
    Assertions.assertEquals("it''s", escapedString("it's", true));
    Assertions.assertEquals("\\'' \" \0 ''''", escapedString("\\' \" \0 ''", true));
    Assertions.assertEquals("🌟''é''\\''", escapedString("🌟'é'\\'", true));
    Assertions.assertEquals("it''s", escapedBytes("it's", true));
    Assertions.assertEquals("\\'' \" \0 ''''", escapedBytes("\\' \" \0 ''", true));

    // string not fitting the remaining buffer, encoded through the byte array path
    char[] chars = new char[5000];
    Arrays.fill(chars, '\'');
    String quotes = new String(chars);
    Assertions.assertEquals(quotes + quotes, escapedString(quotes, false));
    Assertions.assertEquals(quotes + quotes, escapedString(quotes, true));
  }

  @Test
  public void quoteIsDoubledWhenBiggerThanBuffer() throws IOException {
    // escaped value bigger than the maximum buffer size : sent in multiple packets
    byte[] val = new byte[9 * 1024 * 1024];
    for (int i = 0; i < val.length; i++)
      val[i] = (byte) (i % 3 == 0 ? '\'' : (i % 3 == 1 ? '\\' : 'a'));

    for (boolean noBackslashEscapes : new boolean[] {false, true}) {
      ByteArrayOutputStream out = new ByteArrayOutputStream(20 * 1024 * 1024);
      Writer pw = new Writer(out, 0, Integer.MAX_VALUE, new MutableByte(), null);
      pw.writeBytesEscaped(val, val.length, noBackslashEscapes);
      pw.flush();

      // remove packet headers
      byte[] sent = out.toByteArray();
      ByteArrayOutputStream payload = new ByteArrayOutputStream(sent.length);
      int pos = 0;
      while (pos < sent.length) {
        int len =
            (sent[pos] & 0xff) | ((sent[pos + 1] & 0xff) << 8) | ((sent[pos + 2] & 0xff) << 16);
        payload.write(sent, pos + 4, len);
        pos += 4 + len;
      }
      byte[] res = payload.toByteArray();

      int resPos = 0;
      for (int i = 0; i < val.length; i++) {
        if (val[i] == '\'') {
          Assertions.assertEquals('\'', res[resPos++]);
        } else if (val[i] == '\\' && !noBackslashEscapes) {
          Assertions.assertEquals('\\', res[resPos++]);
        }
        Assertions.assertEquals(val[i], res[resPos++]);
      }
      Assertions.assertEquals(res.length, resPos);
    }
  }
}
