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
package cn.edu.tsinghua.iginx.auth;

import static cn.edu.tsinghua.iginx.auth.utils.FilePermissionRuleNameFilters.defaultRules;
import static cn.edu.tsinghua.iginx.auth.utils.FilePermissionRuleNameFilters.udfRulesWithDefault;
import static org.junit.jupiter.api.Assertions.*;

import cn.edu.tsinghua.iginx.auth.entity.FileAccessType;
import cn.edu.tsinghua.iginx.conf.FilePermissionConfig;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Optional;
import org.apache.commons.configuration2.ex.ConfigurationException;
import org.junit.jupiter.api.Test;

public class FilePermissionManagerTest {

  private static final String PERMISSION_CONFIG_FILE = "conf/file-permission-test.properties";
  private static final String PERMISSION_CONFIG_CHINESE_FILE =
      "conf/file-permission-test-chinese.properties";

  @Test
  public void testInit() throws ConfigurationException {
    FilePermissionConfig config = new FilePermissionConfig(PERMISSION_CONFIG_FILE);
    config.reload();
    FilePermissionManager manager = new FilePermissionManager(config);
  }

  @Test
  public void testCheckNull() throws ConfigurationException {
    FilePermissionConfig config = new FilePermissionConfig(PERMISSION_CONFIG_FILE);
    config.reload();
    FilePermissionManager manager = new FilePermissionManager(config);
    try {
      FilePermissionManager.Checker predicate = manager.getChecker(null, null, FileAccessType.READ);
      predicate.test(Paths.get("test"));
      fail("Should throw NullPointerException");
    } catch (NullPointerException ignored) {
    }

    try {
      FilePermissionManager.Checker predicate = manager.getChecker(null, defaultRules(), null);
      predicate.test(Paths.get("test"));
      fail("Should throw NullPointerException");
    } catch (NullPointerException ignored) {
    }

    FilePermissionManager.Checker predicate =
        manager.getChecker(null, defaultRules(), FileAccessType.READ);
    try {
      predicate.test((Path) null);
      fail("Should throw NullPointerException");
    } catch (NullPointerException ignored) {
    }
  }

  @Test
  public void testCheckFallback() throws ConfigurationException {
    FilePermissionConfig config = new FilePermissionConfig(PERMISSION_CONFIG_FILE);
    config.reload();
    FilePermissionManager manager = new FilePermissionManager(config);

    FilePermissionManager.Checker predicate =
        manager.getChecker(null, udfRulesWithDefault(), FileAccessType.EXECUTE);
    assertTrue(predicate.test(Paths.get("udf.py")));
    assertFalse(predicate.test(Paths.get("udf.sh")));
  }

  @Test
  public void testCheckDefaultModule() throws ConfigurationException {
    FilePermissionConfig config = new FilePermissionConfig(PERMISSION_CONFIG_FILE);
    config.reload();
    FilePermissionManager manager = new FilePermissionManager(config);

    FilePermissionManager.Checker predicate =
        manager.getChecker(null, udfRulesWithDefault(), FileAccessType.EXECUTE);
    assertTrue(predicate.test(Paths.get("test.bat")));
  }

  @Test
  public void testCheckDefaultUser() throws ConfigurationException {
    FilePermissionConfig config = new FilePermissionConfig(PERMISSION_CONFIG_FILE);
    config.reload();
    FilePermissionManager manager = new FilePermissionManager(config);

    FilePermissionManager.Checker predicate =
        manager.getChecker("root", udfRulesWithDefault(), FileAccessType.EXECUTE);
    assertTrue(predicate.test(Paths.get("test.sh")));

    FilePermissionManager.Checker rootPredicate =
        manager.getChecker("test", udfRulesWithDefault(), FileAccessType.EXECUTE);
    assertFalse(rootPredicate.test(Paths.get("test.sh")));
  }

  @Test
  public void testCheckDefault() throws ConfigurationException {
    FilePermissionConfig config = new FilePermissionConfig(PERMISSION_CONFIG_FILE);
    config.reload();
    FilePermissionManager manager = new FilePermissionManager(config);

    FilePermissionManager.Checker predicate =
        manager.getChecker(null, udfRulesWithDefault(), FileAccessType.READ);
    assertTrue(predicate.test(Paths.get("test.py")));
  }

  @Test
  public void testCheckEmpty() throws ConfigurationException {
    FilePermissionConfig config = new FilePermissionConfig(PERMISSION_CONFIG_FILE);
    config.reload();
    FilePermissionManager manager = new FilePermissionManager(config);

    FilePermissionManager.Checker predicate = manager.getChecker(null, udfRulesWithDefault());
    assertTrue(predicate.test(Paths.get("test.sh")));
  }

  @Test
  public void testCheckMultiple() throws ConfigurationException {
    FilePermissionConfig config = new FilePermissionConfig(PERMISSION_CONFIG_FILE);
    config.reload();
    FilePermissionManager manager = new FilePermissionManager(config);

    FilePermissionManager.Checker predicate =
        manager.getChecker(
            null, udfRulesWithDefault(), FileAccessType.EXECUTE, FileAccessType.WRITE);
    assertFalse(predicate.test(Paths.get("test.py")));
  }

  @Test
  public void testCheckChinese() throws ConfigurationException {
    FilePermissionConfig config = new FilePermissionConfig(PERMISSION_CONFIG_CHINESE_FILE);
    config.reload();
    FilePermissionManager manager = new FilePermissionManager(config);

    FilePermissionManager.Checker predicate =
        manager.getChecker(
            "测试用户",
            ruleName -> ruleName.equals("第一条规则"),
            FileAccessType.EXECUTE,
            FileAccessType.WRITE);
    assertFalse(predicate.test(Paths.get("不允许.py")));
  }

  @Test
  public void testNormalize() {
    FilePermissionManager.Checker checker = path -> true;

    Optional<Path> p = checker.normalize("test");
    assertTrue(p.isPresent());
    assertEquals(Paths.get("test").toAbsolutePath(), p.get());
  }

  @Test
  public void testDenormalizedAbsolutePath() {
    FilePermissionManager.Checker checker = path -> true;

    Path basePath = Paths.get("test").toAbsolutePath();
    Path testPath = basePath.resolve("../test");

    Optional<Path> p = checker.normalize(testPath.toString());
    assertTrue(p.isPresent());
    assertEquals(Paths.get("test").toAbsolutePath(), p.get());
  }
}
