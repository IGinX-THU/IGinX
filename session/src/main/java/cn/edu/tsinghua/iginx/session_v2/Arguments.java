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
package cn.edu.tsinghua.iginx.session_v2;

import cn.edu.tsinghua.iginx.thrift.DataType;
import cn.edu.tsinghua.iginx.thrift.TaskType;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.List;
import java.util.Objects;

public final class Arguments {

  private Arguments() {}

  private static final String URL_SCHEME = "iginx";

  private static final String URL_FORMAT = "[iginx://]host[:port]";

  public static void checkUrl(final String url, final String name) throws IllegalArgumentException {
    parseUrl(url, name);
  }

  /**
   * Parses an IGinX url of the form {@code [iginx://]host[:port]}. IPv6 hosts must be enclosed in
   * brackets, e.g. {@code [::1]:6888}.
   *
   * @return the parsed url; {@link URI#getPort()} is -1 when no port is given
   * @throws IllegalArgumentException if the url is empty or malformed
   */
  static URI parseUrl(final String url, final String name) throws IllegalArgumentException {
    checkNonEmpty(url, name);
    String trimmed = url.trim();
    String withScheme = trimmed.contains("://") ? trimmed : URL_SCHEME + "://" + trimmed;
    URI uri;
    try {
      uri = new URI(withScheme);
    } catch (URISyntaxException e) {
      throw new IllegalArgumentException(invalidUrlMessage(url, name), e);
    }
    String path = uri.getRawPath();
    if (!URL_SCHEME.equalsIgnoreCase(uri.getScheme())
        || uri.getHost() == null
        || uri.getRawUserInfo() != null
        || (path != null && !path.isEmpty() && !path.equals("/"))
        || uri.getRawQuery() != null
        || uri.getRawFragment() != null) {
      throw new IllegalArgumentException(invalidUrlMessage(url, name));
    }
    if (uri.getPort() != -1 && (uri.getPort() < 1 || uri.getPort() > 65535)) {
      throw new IllegalArgumentException(
          String.format("Invalid port %d in %s: %s", uri.getPort(), name, url));
    }
    return uri;
  }

  private static String invalidUrlMessage(final String url, final String name) {
    return String.format("Invalid %s: %s, expecting %s", name, url, URL_FORMAT);
  }

  public static void checkNonEmpty(final String string, final String name)
      throws IllegalArgumentException {
    if (string == null || string.isEmpty()) {
      throw new IllegalArgumentException("Expecting a non-empty string for " + name);
    }
  }

  public static void checkNotNull(final Object obj, final String name) throws NullPointerException {
    Objects.requireNonNull(obj, () -> "Expecting a not null reference for " + name);
  }

  public static void checkRowKey(long key) {
    if (key == Long.MIN_VALUE || key == Long.MAX_VALUE) {
      throw new IllegalArgumentException("Reserved row key: " + key);
    }
  }

  public static void checkDataType(final Object value, final DataType dataType, final String name)
      throws IllegalStateException {
    switch (dataType) {
      case INTEGER:
        if (!(value instanceof Integer)) {
          throw new IllegalArgumentException("Expecting a integer for " + name);
        }
        break;
      case LONG:
        if (!(value instanceof Long)) {
          throw new IllegalArgumentException("Expecting a long for " + name);
        }
        break;
      case BOOLEAN:
        if (!(value instanceof Boolean)) {
          throw new IllegalArgumentException("Expecting a boolean for " + name);
        }
        break;
      case FLOAT:
        if (!(value instanceof Float)) {
          throw new IllegalArgumentException("Expecting a float for " + name);
        }
        break;
      case DOUBLE:
        if (!(value instanceof Double)) {
          throw new IllegalArgumentException("Expecting a double for " + name);
        }
        break;
      case BINARY:
        if (!(value instanceof byte[])) {
          throw new IllegalArgumentException("Expecting a byte array for " + name);
        }
        break;
    }
  }

  public static <T> void checkListNonEmpty(final List<T> list, final String name) {
    if (list == null || list.isEmpty()) {
      throw new IllegalArgumentException("Expecting a non-empty list for " + name);
    }
  }

  public static void checkTaskType(TaskType expected, TaskType actual) {
    if (actual != null && !expected.equals(actual)) {
      throw new IllegalArgumentException(
          "Expecting task type: " + expected + ", actual: " + actual);
    }
  }
}
