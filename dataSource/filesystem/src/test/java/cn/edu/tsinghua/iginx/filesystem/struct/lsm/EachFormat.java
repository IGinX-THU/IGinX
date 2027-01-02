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
package cn.edu.tsinghua.iginx.filesystem.struct.lsm;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.extension.*;

/**
 * Runs every {@code @TestTemplate} once per file format and passes the format to the constructor.
 */
class EachFormat implements TestTemplateInvocationContextProvider {

  @Override
  public boolean supportsTestTemplate(ExtensionContext context) {
    return true;
  }

  @Override
  public Stream<TestTemplateInvocationContext> provideTestTemplateInvocationContexts(
      ExtensionContext context) {
    return Arrays.stream(FileLsmConfig.Format.values()).map(EachFormat::invocation);
  }

  private static TestTemplateInvocationContext invocation(FileLsmConfig.Format format) {
    return new TestTemplateInvocationContext() {
      @Override
      public String getDisplayName(int index) {
        return "[" + format + "]";
      }

      @Override
      public List<Extension> getAdditionalExtensions() {
        return Collections.singletonList(
            new ParameterResolver() {
              @Override
              public boolean supportsParameter(ParameterContext p, ExtensionContext context) {
                return p.getParameter().getType() == FileLsmConfig.Format.class;
              }

              @Override
              public Object resolveParameter(ParameterContext p, ExtensionContext context) {
                return format;
              }
            });
      }
    };
  }
}
