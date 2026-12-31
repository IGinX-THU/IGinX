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
package cn.edu.tsinghua.iginx.integration.tool;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Timeout.ThreadMode.SEPARATE_THREAD;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectClass;

import java.lang.reflect.Method;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.*;
import javax.tools.JavaCompiler;
import javax.tools.ToolProvider;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.platform.commons.support.AnnotationSupport;
import org.junit.platform.commons.support.HierarchyTraversalMode;
import org.junit.platform.engine.support.descriptor.MethodSource;
import org.junit.platform.launcher.LauncherDiscoveryRequest;
import org.junit.platform.launcher.TestIdentifier;
import org.junit.platform.launcher.TestPlan;
import org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder;
import org.junit.platform.launcher.core.LauncherFactory;

/**
 * JUnit-native discovery and its self-tests; exporting a manifest never runs the selected tests.
 */
public class JUnitDiscoveryTest {
  @TempDir Path temporary;

  static Map<String, Boolean> discover(Class<?> type) {
    if (AnnotationSupport.isAnnotated(type, Disabled.class)) {
      throw new IllegalArgumentException("Unsupported disabled class: " + type.getName());
    }
    LauncherDiscoveryRequest request =
        LauncherDiscoveryRequestBuilder.request().selectors(selectClass(type)).build();
    TestPlan plan = LauncherFactory.create().discover(request);
    Map<String, Boolean> methods = new TreeMap<>();
    Set<Method> discovered = new HashSet<>();
    for (TestIdentifier engine : plan.getRoots()) {
      for (TestIdentifier container : plan.getChildren(engine)) {
        for (TestIdentifier test : plan.getChildren(container)) {
          // The report check compares plain method names. Fail closed for anything that is reported
          // under another name: parameterized, dynamic and nested tests, and other engines.
          if (!engine.getUniqueId().equals("[engine:junit-jupiter]")
              || !test.isTest()
              || !(test.getSource().orElse(null) instanceof MethodSource)) {
            throw new IllegalArgumentException("Unsupported kind of test: " + test.getUniqueId());
          }
          Method method = ((MethodSource) test.getSource().get()).getJavaMethod();
          discovered.add(method);
          if (method.getParameterCount() != 0
              || methods.put(
                      method.getName(), AnnotationSupport.isAnnotated(method, Disabled.class))
                  != null) {
            throw new IllegalArgumentException("Invalid or duplicate test method: " + method);
          }
        }
      }
    }
    // JUnit 5 leaves out a private or static test method without an error.
    for (Method method :
        AnnotationSupport.findAnnotatedMethods(type, Test.class, HierarchyTraversalMode.TOP_DOWN)) {
      if (!discovered.contains(method)) {
        throw new IllegalArgumentException("Invalid test method, JUnit skips it: " + method);
      }
    }
    if (!methods.containsValue(false)) {
      throw new IllegalArgumentException("No runnable JUnit methods: " + type.getName());
    }
    return methods;
  }

  static void writeManifest(List<Class<?>> classes, Path output) throws Exception {
    if (classes.isEmpty() || new HashSet<>(classes).size() != classes.size()) {
      throw new IllegalArgumentException("Expected a nonempty list of distinct test classes");
    }
    List<String> lines = new ArrayList<>();
    for (Class<?> type : classes) {
      for (Map.Entry<String, Boolean> test : discover(type).entrySet()) {
        lines.add(type.getName() + "\t" + test.getKey() + "\t" + test.getValue());
      }
    }
    // Publish only after every selected class was discovered successfully.
    Files.createDirectories(output.toAbsolutePath().getParent());
    Files.write(output, lines, StandardCharsets.UTF_8);
  }

  @Test
  @Timeout(value = 30, threadMode = SEPARATE_THREAD)
  public void exportRequestedClasses() throws Exception {
    String names = System.getProperty("iginx.regression.classes");
    String output = System.getProperty("iginx.regression.output");
    // Ordinary unit-test runs exercise the self-tests below without requesting a CI manifest.
    if (names == null && output == null) {
      return;
    }
    assertNotNull(names, "iginx.regression.classes is required");
    assertNotNull(output, "iginx.regression.output is required");
    List<Class<?>> classes = new ArrayList<>();
    for (String name : names.split(",", -1)) {
      classes.add(Class.forName(name, false, getClass().getClassLoader()));
    }
    writeManifest(classes, Paths.get(output));
  }

  @Test
  public void discoversInheritedTestsAndExplicitIgnoresWithoutRunningThem() throws Exception {
    Map<String, Boolean> expected = new TreeMap<>();
    expected.put("inherited", false);
    expected.put("current", false);
    expected.put("disabled", true);
    assertEquals(expected, discover(ChildFixture.class));
  }

  @Test
  public void rejectsIgnoredClassesAndCustomRunners() {
    for (Class<?> type :
        Arrays.asList(
            IgnoredFixture.class,
            ParameterizedFixture.class,
            NestedFixture.class,
            JUnit4Fixture.class)) {
      IllegalArgumentException error =
          assertThrows(IllegalArgumentException.class, () -> discover(type), type.getName());
      assertTrue(error.getMessage().contains("Unsupported"), error.getMessage());
    }
  }

  @Test
  public void rejectsInvalidAndEmptyTestClasses() {
    for (Class<?> type :
        Arrays.asList(ParameterFixture.class, PrivateFixture.class, StaticFixture.class)) {
      IllegalArgumentException error =
          assertThrows(IllegalArgumentException.class, () -> discover(type), type.getName());
      assertTrue(error.getMessage().contains("Invalid"), error.getMessage());
    }
    IllegalArgumentException error =
        assertThrows(IllegalArgumentException.class, () -> discover(EmptyFixture.class));
    assertTrue(error.getMessage().contains("No runnable"), error.getMessage());
  }

  @Test
  public void rejectsAnEntirelyIgnoredMethodSet() throws Exception {
    try {
      discover(AllIgnoredFixture.class);
      fail("Expected empty runnable coverage to fail");
    } catch (IllegalArgumentException expected) {
      assertTrue(expected.getMessage().contains("No runnable"));
    }
  }

  @Test
  @Timeout(value = 30, threadMode = SEPARATE_THREAD)
  public void longAnnotationTextCommentsAndStringsCannotAffectDiscovery() throws Exception {
    Path directory = Files.createDirectory(temporary.resolve("source with spaces"));
    StringBuilder text = new StringBuilder("@A ");
    for (int i = 0; i < 5000; i++) {
      text.append(" @A");
    }
    String source =
        "public class DiscoveryTextFixture extends "
            + ParentFixture.class.getCanonicalName()
            + " {\n"
            + "String text = \""
            + text
            + " !\";\n"
            + "String fake = \"@Test public void imaginary() {}\";\n"
            + "String url = \"http://example.test/(value)\";\n"
            + "/* @Test public void inComment() {} */\n"
            + "@org.junit.jupiter.api.Test @org.junit.jupiter.api.Timeout(5) @SuppressWarnings({\"a\", \"b\"}) "
            + "public void actual() { throw new AssertionError(\"executed\"); }\n"
            + "@org.junit.jupiter.api.Disabled(\"reason (with parentheses)\") "
            + "@org.junit.jupiter.api.Test "
            + "public void disabled() {}\n}";
    Path file = directory.resolve("DiscoveryTextFixture.java");
    Files.write(file, source.getBytes(StandardCharsets.UTF_8));
    JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
    assertNotNull(compiler, "Discovery regression requires a JDK");
    String classpath =
        System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
    assertEquals(
        0,
        compiler.run(
            null,
            null,
            null,
            "-encoding",
            "UTF-8",
            "-classpath",
            classpath,
            "-d",
            directory.toString(),
            file.toString()));
    try (URLClassLoader loader =
        new URLClassLoader(new URL[] {directory.toUri().toURL()}, getClass().getClassLoader())) {
      Map<String, Boolean> expected = new TreeMap<>();
      expected.put("actual", false);
      expected.put("disabled", true);
      expected.put("inherited", false);
      assertEquals(expected, discover(Class.forName("DiscoveryTextFixture", false, loader)));
    }
  }

  @Test
  public void writesCompleteManifestAndRejectsDuplicateClasses() throws Exception {
    Path output = temporary.resolve("manifest.tsv");
    writeManifest(Collections.<Class<?>>singletonList(ChildFixture.class), output);
    String prefix = ChildFixture.class.getName() + "\t";
    assertEquals(
        Arrays.asList(
            prefix + "current\tfalse", prefix + "disabled\ttrue", prefix + "inherited\tfalse"),
        Files.readAllLines(output, StandardCharsets.UTF_8));
    for (List<Class<?>> invalid :
        Arrays.asList(
            Collections.<Class<?>>emptyList(),
            Arrays.<Class<?>>asList(ChildFixture.class, ChildFixture.class))) {
      try {
        writeManifest(invalid, output);
        fail("Expected invalid class list to fail");
      } catch (IllegalArgumentException expected) {
        assertTrue(expected.getMessage().contains("distinct"));
      }
    }
  }

  public static class ParentFixture {
    @BeforeAll
    public static void before() {
      throw new AssertionError("Discovery must not execute setup");
    }

    @Test
    public void inherited() {
      throw new AssertionError("Discovery must not execute inherited tests");
    }
  }

  public static class ChildFixture extends ParentFixture {
    @Test
    @Timeout(value = 5, threadMode = SEPARATE_THREAD)
    public void current() {
      throw new AssertionError("Discovery must not execute tests");
    }

    @Disabled("existing explicit exclusion")
    @Test
    public void disabled() {}
  }

  @Disabled("class exclusion must not hide a regression")
  public static class IgnoredFixture extends ParentFixture {}

  public static class ParameterizedFixture extends ParentFixture {
    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    public void repeated(int parameter) {}
  }

  public static class NestedFixture extends ParentFixture {
    @Nested
    class Inner {
      @Test
      public void nested() {}
    }
  }

  public static class JUnit4Fixture {
    @org.junit.Test
    public void old() {}
  }

  public static class ParameterFixture {
    @Test
    public void invalid(String parameter) {}
  }

  public static class PrivateFixture extends ParentFixture {
    @Test
    private void invalid() {}
  }

  public static class StaticFixture extends ParentFixture {
    @Test
    public static void invalid() {}
  }

  public static class EmptyFixture {}

  public static class AllIgnoredFixture {
    @Disabled
    @Test
    public void disabled() {}
  }
}
