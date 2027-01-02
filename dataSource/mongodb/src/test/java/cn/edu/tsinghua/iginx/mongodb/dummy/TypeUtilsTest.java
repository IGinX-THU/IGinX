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
package cn.edu.tsinghua.iginx.mongodb.dummy;

import org.bson.*;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class TypeUtilsTest {

  @Test
  public void jsonCodec() {
    // test BsonBoolean
    BsonBoolean bsonBoolean = new BsonBoolean(true);
    String boolJson = TypeUtils.toJson(bsonBoolean);
    Assertions.assertEquals("true", boolJson);
    BsonValue bsonBooleanParsed = TypeUtils.parseJson(boolJson);
    Assertions.assertEquals(bsonBoolean, bsonBooleanParsed);

    // test BsonInt32
    BsonInt32 bsonInt32 = new BsonInt32(1);
    String intJson = TypeUtils.toJson(bsonInt32);
    Assertions.assertEquals("1", intJson);
    BsonValue bsonInt32Parsed = TypeUtils.parseJson(intJson);
    Assertions.assertEquals(new BsonInt32(1), bsonInt32Parsed);

    // test BsonInt64
    BsonInt64 bsonInt64 = new BsonInt64(Long.MAX_VALUE);
    String longJson = TypeUtils.toJson(bsonInt64);
    Assertions.assertEquals(String.valueOf(Long.MAX_VALUE), longJson);
    BsonValue bsonInt64Parsed = TypeUtils.parseJson(longJson);
    Assertions.assertEquals(bsonInt64, bsonInt64Parsed);

    // test BsonDouble
    BsonDouble bsonDouble = new BsonDouble(1.0);
    String doubleJson = TypeUtils.toJson(bsonDouble);
    Assertions.assertEquals("1.0", doubleJson);
    BsonValue bsonDoubleParsed = TypeUtils.parseJson(doubleJson);
    Assertions.assertEquals(bsonDouble, bsonDoubleParsed);

    // test BsonString
    BsonString bsonString = new BsonString("test");
    String strJson = TypeUtils.toJson(bsonString);
    Assertions.assertEquals("test", strJson);
    BsonValue bsonStringParsed = TypeUtils.parseJson(strJson);
    Assertions.assertEquals(bsonString, bsonStringParsed);

    // test Binary
    BsonBinary bsonBinary = new BsonBinary(new byte[] {1, 2, 3});
    String binaryJson = TypeUtils.toJson(bsonBinary);
    Assertions.assertEquals(
        "new BinData(0, \"AQID\")", binaryJson); // "AQID" is base64 encoded "1, 2, 3"
    BsonValue bsonBinaryParsed = TypeUtils.parseJson(binaryJson);
    Assertions.assertEquals(bsonBinary, bsonBinaryParsed);

    // test BsonObjectId
    BsonObjectId bsonObjectId = new BsonObjectId(new ObjectId());
    String oidJson = TypeUtils.toJson(bsonObjectId);
    Assertions.assertEquals("ObjectId(\"" + bsonObjectId.getValue().toHexString() + "\")", oidJson);
    BsonValue bsonObjectIdParsed = TypeUtils.parseJson(oidJson);
    Assertions.assertEquals(bsonObjectId, bsonObjectIdParsed);

    // test BsonPattern
    BsonRegularExpression bsonPattern = new BsonRegularExpression(".*");
    String patternJson = TypeUtils.toJson(bsonPattern);
    Assertions.assertEquals("/.*/", patternJson);
    BsonValue bsonPatternParsed = TypeUtils.parseJson(patternJson);
    Assertions.assertEquals(bsonPattern, bsonPatternParsed);
  }
}
