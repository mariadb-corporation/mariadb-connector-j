// SPDX-License-Identifier: LGPL-2.1-or-later
// Copyright (c) 2012-2014 Monty Program Ab
// Copyright (c) 2015-2026 MariaDB plc
package org.mariadb.jdbc.client;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import org.mariadb.jdbc.MariaDbBlob;

/** Packet buffer */
public final class ReadableByteBuf {
  // multi-byte integers are read through VarHandle views: one bounds-checked intrinsic access
  // instead of a shift-and-mask sequence per byte (the protocol is little-endian)
  private static final VarHandle SHORT_LE =
      MethodHandles.byteArrayViewVarHandle(short[].class, ByteOrder.LITTLE_ENDIAN);
  private static final VarHandle INT_LE =
      MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);
  private static final VarHandle INT_BE =
      MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.BIG_ENDIAN);
  private static final VarHandle LONG_LE =
      MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);
  private static final VarHandle LONG_BE =
      MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN);

  /** buffer */
  public byte[] buf;

  /** current position reading buffer */
  public int pos;

  /** row data limit */
  private int limit;

  /**
   * Packet buffer constructor
   *
   * @param buf buffer
   * @param limit buffer limit
   */
  public ReadableByteBuf(byte[] buf, int limit) {
    this.pos = 0;
    this.buf = buf;
    this.limit = limit;
  }

  /**
   * Packet buffer constructor, limit being the buffer length
   *
   * @param buf buffer
   */
  public ReadableByteBuf(byte[] buf) {
    this.pos = 0;
    this.buf = buf;
    this.limit = buf.length;
  }

  public int readableBytes() {
    return limit - pos;
  }

  public int pos() {
    return pos;
  }

  public byte[] buf() {
    return buf;
  }

  public void buf(byte[] buf, int limit, int pos) {
    this.buf = buf;
    this.limit = limit;
    this.pos = pos;
  }

  public void pos(int pos) {
    this.pos = pos;
  }

  public void skip() {
    pos++;
  }

  public void skip(int length) {
    pos += length;
  }

  /**
   * Skip a length-encoded field.
   *
   * <p>The length is server-declared: it must fit in what remains of the packet, whatever its
   * encoding. Skipping past the packet would otherwise end in an unchecked exception on the next
   * read, and an 8-byte length not fitting an int could move the position backward, the following
   * fields then being silently read from the wrong bytes.
   *
   * @throws SQLException if the declared length exceeds the bytes remaining in the packet
   */
  public void skipLengthEncoded() throws SQLException {
    byte len = buf[pos++];
    long length;
    switch (len) {
      case (byte) 251:
        return;
      case (byte) 252:
        length = readUnsignedShort();
        break;
      case (byte) 253:
        length = readUnsignedMedium();
        break;
      case (byte) 254:
        length = readLong();
        break;
      default:
        length = len & 0xff;
    }
    // a negative value is an unsigned 8-byte length above Long.MAX_VALUE
    if (length < 0 || length > limit - pos) throw invalidSkipLength(length);
    pos += (int) length;
  }

  private SQLException invalidSkipLength(long length) {
    return new SQLException(
        "Invalid length-encoded field length "
            + Long.toUnsignedString(length)
            + ": exceeds the "
            + (limit - pos)
            + " bytes remaining in packet");
  }

  public MariaDbBlob readBlob(int length) {
    pos += length;
    return MariaDbBlob.safeMariaDbBlob(buf, pos - length, length);
  }

  public long atoll(int length) {
    boolean negate = false;
    int idx = 0;
    long result = 0;

    if (length > 0 && buf[pos] == 45) { // minus sign
      negate = true;
      pos++;
      idx++;
    }

    while (idx++ < length) {
      result = result * 10 + buf[pos++] - 48;
    }

    return negate ? -result : result;
  }

  public long atoull(int length) {
    long result = 0;
    for (int idx = 0; idx < length; idx++) {
      result = result * 10 + buf[pos++] - 48;
    }
    return result;
  }

  public byte getByte() {
    return buf[pos];
  }

  public byte getByte(int index) {
    return buf[index];
  }

  public short getUnsignedByte() {
    return (short) (buf[pos] & 0xff);
  }

  public long readLongLengthEncodedNotNull() {
    int type = (buf[pos++] & 0xff);
    if (type < 251) return type;
    switch (type) {
      case 252: // 0xfc
        return readUnsignedShort();
      case 253: // 0xfd
        return readUnsignedMedium();
      default: // 0xfe
        return readLong();
    }
  }

  /**
   * Read a length-encoded integer as an int.
   *
   * <p>Length-encoded integers are unsigned on the wire, so a value that does not fit a
   * non-negative int is malformed. Every caller uses the result as a length or a count, so
   * returning it verbatim would let a server drive negative array sizes ({@link
   * NegativeArraySizeException}) or silently truncate to an unrelated value. The range is validated
   * here rather than at each call site.
   *
   * @return decoded value, always in range [0, {@link Integer#MAX_VALUE}]
   * @throws IllegalArgumentException if the encoded value does not fit a non-negative int
   */
  public int readIntLengthEncodedNotNull() {
    int type = (buf[pos++] & 0xff);
    if (type < 251) return type;
    switch (type) {
      case 252:
        return readUnsignedShort();
      case 253:
        return readUnsignedMedium();
      case 254:
        long val = readLong();
        if (val < 0 || val > Integer.MAX_VALUE) {
          throw new IllegalArgumentException(
              "invalid length-encoded value: " + Long.toUnsignedString(val));
        }
        return (int) val;
      default:
        return type;
    }
  }

  /**
   * Identifier can have a max length of 256 (alias) So no need to check whole length encoding.
   *
   * @return current pos
   */
  public int skipIdentifier() {
    int l = (buf[pos++] & 0xff);
    if (l < 251) {
      pos += l;
      return pos;
    }
    int val = readUnsignedShort();
    pos += val;
    return pos;
  }

  /**
   * Read a nullable length-encoded integer as an Integer.
   *
   * <p>Same range validation as {@link #readIntLengthEncodedNotNull()}: the 8-byte form is rejected
   * when it does not fit a non-negative int instead of being silently narrowed.
   *
   * @return decoded value in range [0, {@link Integer#MAX_VALUE}], or null for the NULL marker
   * @throws IllegalArgumentException if the encoded value does not fit a non-negative int
   */
  public Integer readLength() {
    int type = readUnsignedByte();
    switch (type) {
      case 251:
        return null;
      case 252:
        return readUnsignedShort();
      case 253:
        return readUnsignedMedium();
      case 254:
        long val = readLong();
        if (val < 0 || val > Integer.MAX_VALUE) {
          throw new IllegalArgumentException(
              "invalid length-encoded value: " + Long.toUnsignedString(val));
        }
        return (int) val;
      default:
        return type;
    }
  }

  /**
   * Ensure a server-declared length fits in the bytes remaining in this buffer.
   *
   * <p>Declared lengths come from the server. Allocating or copying before checking them against
   * the packet would let a rogue server drive a multi-gigabyte allocation or an out-of-bounds read
   * from a packet of a few bytes, so every read that consumes a declared length goes through this
   * check first.
   *
   * @param length server-declared length
   * @throws IllegalArgumentException if the length is negative or exceeds the readable bytes
   */
  public void checkLength(int length) {
    if (length < 0 || length > readableBytes()) {
      throw new IllegalArgumentException(
          "invalid length-encoded value: declared "
              + length
              + " bytes, but only "
              + readableBytes()
              + " remaining in packet");
    }
  }

  public byte readByte() {
    return buf[pos++];
  }

  public short readUnsignedByte() {
    return (short) (buf[pos++] & 0xff);
  }

  public short readShort() {
    short value = (short) SHORT_LE.get(buf, pos);
    pos += 2;
    return value;
  }

  public int readUnsignedShort() {
    int value = (short) SHORT_LE.get(buf, pos) & 0xffff;
    pos += 2;
    return value;
  }

  public int readMedium() {
    int value = readUnsignedMedium();
    if ((value & 0x800000) != 0) {
      value |= 0xff000000;
    }
    return value;
  }

  public int readUnsignedMedium() {
    return ((buf[pos++] & 0xff) + ((buf[pos++] & 0xff) << 8) + ((buf[pos++] & 0xff) << 16));
  }

  public int readInt() {
    int value = (int) INT_LE.get(buf, pos);
    pos += 4;
    return value;
  }

  public int readIntBE() {
    int value = (int) INT_BE.get(buf, pos);
    pos += 4;
    return value;
  }

  public long readUnsignedInt() {
    long value = (int) INT_LE.get(buf, pos) & 0xffffffffL;
    pos += 4;
    return value;
  }

  public long readLong() {
    long value = (long) LONG_LE.get(buf, pos);
    pos += 8;
    return value;
  }

  public long readLongBE() {
    long value = (long) LONG_BE.get(buf, pos);
    pos += 8;
    return value;
  }

  public void readBytes(byte[] dst) {
    System.arraycopy(buf, pos, dst, 0, dst.length);
    pos += dst.length;
  }

  /**
   * Read {@code length} bytes into a new array. The length is not checked here: a caller passing a
   * server-declared length must first check it against {@link #readableBytes()}, as the column
   * metadata and OK packet parsers do, so that no allocation is sized from an unchecked value.
   *
   * @param length number of bytes to read
   * @return the bytes read
   */
  public byte[] readBytes(int length) {
    byte[] dst = new byte[length];
    System.arraycopy(buf, pos, dst, 0, length);
    pos += length;
    return dst;
  }

  public byte[] readBytesNullEnd() {
    int initialPosition = pos;
    int cnt = 0;
    while (readableBytes() > 0 && (buf[pos++] != 0)) {
      cnt++;
    }
    byte[] dst = new byte[cnt];
    System.arraycopy(buf, initialPosition, dst, 0, dst.length);
    return dst;
  }

  public ReadableByteBuf readLengthBuffer() {
    int len = this.readIntLengthEncodedNotNull();
    checkLength(len);

    ReadableByteBuf b = new ReadableByteBuf(buf, pos + len);
    b.pos = pos;
    pos += len;
    return b;
  }

  public String readString(int length) {
    pos += length;
    return new String(buf, pos - length, length, StandardCharsets.UTF_8);
  }

  public String readAscii(int length) {
    pos += length;
    return new String(buf, pos - length, length, StandardCharsets.US_ASCII);
  }

  public String readStringNullEnd() {
    int initialPosition = pos;
    int cnt = 0;
    while (readableBytes() > 0 && (buf[pos++] != 0)) {
      cnt++;
    }
    return new String(buf, initialPosition, cnt, StandardCharsets.UTF_8);
  }

  public String readStringEof() {
    if (pos > limit) {
      throw new IllegalArgumentException(
          "invalid packet: position " + pos + " is beyond packet length " + limit);
    }
    int initialPosition = pos;
    pos = limit;
    return new String(buf, initialPosition, pos - initialPosition, StandardCharsets.UTF_8);
  }

  public float readFloat() {
    return Float.intBitsToFloat(readInt());
  }

  public double readDouble() {
    return Double.longBitsToDouble(readLong());
  }

  public double readDoubleBE() {
    return Double.longBitsToDouble(readLongBE());
  }
}
