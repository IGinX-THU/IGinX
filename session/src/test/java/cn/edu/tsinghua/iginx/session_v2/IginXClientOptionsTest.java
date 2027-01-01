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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

public class IginXClientOptionsTest {

  private static IginXClientOptions fromUrl(String url) {
    return IginXClientOptions.builder().url(url).build();
  }

  private static void assertHostPort(String url, String host, int port) {
    IginXClientOptions options = fromUrl(url);
    assertEquals(host, options.getHost());
    assertEquals(port, options.getPort());
  }

  @Test
  public void testValidUrls() {
    assertHostPort("127.0.0.1:6888", "127.0.0.1", 6888);
    assertHostPort("localhost:6667", "localhost", 6667);
    assertHostPort("iginx://localhost:6667", "localhost", 6667);
    assertHostPort("IGINX://localhost:6667/", "localhost", 6667);
    assertHostPort(" 127.0.0.1:6888 ", "127.0.0.1", 6888);
    assertHostPort("[::1]:7000", "::1", 7000);
  }

  @Test
  public void testDefaultPort() {
    assertHostPort("localhost", "localhost", IginXClientOptions.DEFAULT_PORT);
    assertHostPort("iginx://127.0.0.1", "127.0.0.1", IginXClientOptions.DEFAULT_PORT);
  }

  @Test
  public void testUrlKeepsCredentials() {
    IginXClientOptions options =
        IginXClientOptions.builder().url("localhost:6888").username("u").password("p").build();
    assertEquals("u", options.getUsername());
    assertEquals("p", options.getPassword());
  }

  @Test
  public void testInvalidUrls() {
    String[] invalid = {
      "",
      "   ",
      "localhost:abc",
      "localhost:0",
      "localhost:70000",
      "http://localhost:6888",
      "iginx://user@localhost:6888",
      "localhost:6888/path",
      "localhost:6888?a=b",
      "::1:6888",
    };
    for (String url : invalid) {
      assertThrows(IllegalArgumentException.class, () -> fromUrl(url), url);
    }
    assertThrows(IllegalArgumentException.class, () -> fromUrl(null));
  }
}
