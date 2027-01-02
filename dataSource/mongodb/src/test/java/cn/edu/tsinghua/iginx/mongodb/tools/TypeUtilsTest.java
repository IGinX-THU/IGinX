/*
 * IGinX - the polystore system with high performance
 * Copyright (C) Tsinghua University
 * TSIGinX@gmail.com
 *
 * This program is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License as published by the Free Software Foundation; either
 * version 3 of the License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
 * Lesser General Public License for more details.
 *
 * You should have received a copy of the GNU Lesser General Public License
 * along with this program; if not, write to the Free Software Foundation,
 * Inc., 51 Franklin Street, Fifth Floor, Boston, MA  02110-1301, USA.
 */
package cn.edu.tsinghua.iginx.mongodb.tools;

import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.thrift.DataType;
import java.nio.charset.StandardCharsets;
import org.bson.BsonBinary;
import org.bson.BsonBinarySubType;
import org.bson.BsonValue;
import org.junit.jupiter.api.Test;

public class TypeUtilsTest {

  @Test
  public void textIsStoredAsString() {
    byte[] text = "中文 abc\n".getBytes(StandardCharsets.UTF_8);
    BsonValue value = TypeUtils.toBsonValue(DataType.BINARY, text);
    assertTrue(value.isString());
    assertArrayEquals(text, (byte[]) TypeUtils.toObject(value));
  }

  @Test
  public void bytesAreStoredAsUserDefinedBinary() {
    byte[][] samples = {{(byte) 0x89, 'P', 'N', 'G'}, {'a', 0, 'b'}};
    for (byte[] bytes : samples) {
      BsonValue value = TypeUtils.toBsonValue(DataType.BINARY, bytes);
      assertTrue(value.isBinary());
      assertEquals(BsonBinarySubType.USER_DEFINED.getValue(), value.asBinary().getType());
      assertArrayEquals(bytes, (byte[]) TypeUtils.toObject(value));
    }
  }

  @Test
  public void floatKeepsDefaultSubtype() {
    for (float f : new float[] {0f, 1.5f, -3.25f, Float.MAX_VALUE}) {
      BsonValue value = TypeUtils.toBsonValue(DataType.FLOAT, f);
      assertEquals(BsonBinarySubType.BINARY.getValue(), ((BsonBinary) value).getType());
      assertEquals(f, (Float) TypeUtils.toObject(value), 0f);
    }
  }
}
