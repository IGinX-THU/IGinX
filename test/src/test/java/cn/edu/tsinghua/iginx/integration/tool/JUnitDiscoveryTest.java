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

import static org.junit.Assert.*;

import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.*;
import javax.tools.JavaCompiler;
import javax.tools.ToolProvider;
import org.junit.*;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.Description;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.junit.runners.Parameterized;

/**
 * JUnit-native discovery and its self-tests; exporting a manifest never runs the selected tests.
 */
public class JUnitDiscoveryTest {
  @Rule public TemporaryFolder temporary = new TemporaryFolder();

  static Map<String, Boolean> discover(Class<?> type) throws Exception {
    // Focused regressions currently use ordinary JUnit 4. Fail closed if that contract changes:
    // parameterized/custom runners need a report-name mapping and must not silently lose methods.
    if (type.isAnnotationPresent(RunWith.class) || type.isAnnotationPresent(Ignore.class)) {
      throw new IllegalArgumentException("Unsupported runner or ignored class: " + type.getName());
    }
    Description description = new BlockJUnit4ClassRunner(type).getDescription();
    Map<String, Boolean> methods = new TreeMap<>();
    for (Description test : description.getChildren()) {
      String name = test.getMethodName();
      if (!test.isTest()
          || name == null
          || test.getAnnotation(Test.class) == null
          || methods.put(name, test.getAnnotation(Ignore.class) != null) != null) {
        throw new IllegalArgumentException("Invalid or duplicate JUnit description: " + test);
      }
    }
    if (methods.isEmpty() || !methods.containsValue(false)) {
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

  @Test(timeout = 30000)
  public void exportRequestedClasses() throws Exception {
    String names = System.getProperty("iginx.regression.classes");
    String output = System.getProperty("iginx.regression.output");
    // Ordinary unit-test runs exercise the self-tests below without requesting a CI manifest.
    if (names == null && output == null) {
      return;
    }
    assertNotNull("iginx.regression.classes is required", names);
    assertNotNull("iginx.regression.output is required", output);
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
  public void rejectsIgnoredClassesAndCustomRunners() throws Exception {
    for (Class<?> type : Arrays.asList(IgnoredFixture.class, CustomRunnerFixture.class)) {
      try {
        discover(type);
        fail("Expected unsupported class to fail: " + type);
      } catch (IllegalArgumentException expected) {
        assertTrue(expected.getMessage().contains("Unsupported"));
      }
    }
  }

  @Test
  public void rejectsInvalidAndEmptyTestClasses() throws Exception {
    for (Class<?> type : Arrays.asList(InvalidFixture.class, EmptyFixture.class)) {
      try {
        discover(type);
        fail("Expected JUnit initialization to fail: " + type);
      } catch (org.junit.runners.model.InitializationError expected) {
        assertFalse(expected.getCauses().isEmpty());
      }
    }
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

  @Test(timeout = 30000)
  public void longAnnotationTextCommentsAndStringsCannotAffectDiscovery() throws Exception {
    Path directory = temporary.newFolder("source with spaces").toPath();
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
            + "@org.junit.Test(timeout=5000) @SuppressWarnings({\"a\", \"b\"}) "
            + "public void actual() { throw new AssertionError(\"executed\"); }\n"
            + "@org.junit.Ignore(\"reason (with parentheses)\") @org.junit.Test "
            + "public void disabled() {}\n}";
    Path file = directory.resolve("DiscoveryTextFixture.java");
    Files.write(file, source.getBytes(StandardCharsets.UTF_8));
    JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
    assertNotNull("Discovery regression requires a JDK", compiler);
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
    Path output = temporary.getRoot().toPath().resolve("manifest.tsv");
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
    @BeforeClass
    public static void before() {
      throw new AssertionError("Discovery must not execute setup");
    }

    @Test
    public void inherited() {
      throw new AssertionError("Discovery must not execute inherited tests");
    }
  }

  public static class ChildFixture extends ParentFixture {
    @Test(timeout = 5000)
    public void current() {
      throw new AssertionError("Discovery must not execute tests");
    }

    @Ignore("existing explicit exclusion")
    @Test
    public void disabled() {}
  }

  @Ignore("class exclusion must not hide a regression")
  public static class IgnoredFixture extends ParentFixture {}

  @RunWith(Parameterized.class)
  public static class CustomRunnerFixture extends ParentFixture {}

  public static class InvalidFixture {
    @Test
    public void invalid(String parameter) {}
  }

  public static class EmptyFixture {}

  public static class AllIgnoredFixture {
    @Ignore
    @Test
    public void disabled() {}
  }
}
