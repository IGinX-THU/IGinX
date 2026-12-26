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
package cn.edu.tsinghua.iginx.relational;

import cn.edu.tsinghua.iginx.relational.tools.BinaryShadowUtils;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.Base64;
import java.util.Locale;
import java.util.UUID;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A per-unit dictionary, created only for collisions. Physical tables always end in
 * _&lt;number&gt;.
 */
final class ColumnMappings {
  private static final Logger LOGGER = LoggerFactory.getLogger(ColumnMappings.class);
  private static final String TABLE = "IGX$COLUMN$V1";
  private static final String PREFIX = "IGX$1$";
  private static final Pattern ID =
      Pattern.compile("IGX\\$1\\$[0-9a-f]{32}", Pattern.CASE_INSENSITIVE);

  private final Connection connection;
  private final String table;
  private final String quotedTable;

  // Use the spelling JDBC returns for the quoted dictionary in both metadata queries and DDL.
  // Column case rules are independent: e.g. MySQL may preserve tables but fold columns.
  static String tableName(DatabaseMetaData metadata) {
    try {
      if (metadata.storesLowerCaseQuotedIdentifiers()) {
        return TABLE.toLowerCase(Locale.ROOT);
      }
    } catch (SQLException e) {
      LOGGER.warn("Cannot determine quoted table case, keeping the original dictionary name", e);
    }
    return TABLE;
  }

  ColumnMappings(Connection connection, String table, String quotedTable) {
    this.connection = connection;
    this.table = table;
    this.quotedTable = quotedTable;
  }

  static boolean isMapped(String name) {
    return ID.matcher(BinaryShadowUtils.isShadow(name) ? BinaryShadowUtils.toBase(name) : name)
        .matches();
  }

  // The table already supplies the path prefix. Include the canonical tag suffix in the ID.
  // The persisted original, not the hash, is authoritative; reject any mismatch before DDL/DML.
  private static String id(String logical) {
    return PREFIX
        + UUID.nameUUIDFromBytes(logical.getBytes(StandardCharsets.UTF_8))
            .toString()
            .replace("-", "");
  }

  private String lookup(String physical) throws SQLException {
    try (PreparedStatement statement =
        connection.prepareStatement("SELECT igx_name FROM " + quotedTable + " WHERE igx_id = ?")) {
      statement.setString(1, physical);
      try (ResultSet rows = statement.executeQuery()) {
        if (!rows.next()) {
          return null;
        }
        String logical;
        try {
          logical =
              new String(Base64.getDecoder().decode(rows.getString(1)), StandardCharsets.UTF_8);
        } catch (IllegalArgumentException e) {
          throw new SQLException("Invalid column mapping for " + physical, e);
        }
        if (!id(logical).equals(physical) || rows.next()) {
          throw new SQLException("Ambiguous column mapping for " + physical);
        }
        return logical;
      }
    }
  }

  String decode(String physical) throws SQLException {
    boolean shadow = BinaryShadowUtils.isShadow(physical);
    String logical = lookup(shadow ? BinaryShadowUtils.toBase(physical) : physical);
    if (logical == null) {
      throw new SQLException("Missing column mapping for " + physical);
    }
    return shadow ? BinaryShadowUtils.toShadow(logical) : logical;
  }

  String reserve(String logical, String catalog, String schema) throws SQLException {
    boolean exists = false;
    try (ResultSet rows =
        connection.getMetaData().getTables(catalog, schema, table, new String[] {"TABLE"})) {
      while (rows.next()) {
        if (table.equals(rows.getString("TABLE_NAME"))) {
          exists = true;
          break;
        }
      }
    }
    if (!exists) {
      try (Statement statement = connection.createStatement()) {
        statement.execute(
            "CREATE TABLE "
                + quotedTable
                + " (igx_id VARCHAR(48) PRIMARY KEY, igx_name VARCHAR(2048) NOT NULL)");
      }
    }
    String physical = id(logical);
    String previous = lookup(physical);
    if (previous == null) {
      try (PreparedStatement statement =
          connection.prepareStatement(
              "INSERT INTO " + quotedTable + " (igx_id, igx_name) VALUES (?, ?)")) {
        statement.setString(1, physical);
        statement.setString(
            2, Base64.getEncoder().encodeToString(logical.getBytes(StandardCharsets.UTF_8)));
        statement.executeUpdate();
      }
    } else if (!previous.equals(logical)) {
      throw new SQLException("Column ID collision for " + physical);
    }
    return physical;
  }
}
