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
package cn.edu.tsinghua.iginx.engine.logical.utils;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

public class PatternCoverTest {

  @Test
  public void testPatternCoversMatchedColumns() {
    assertTrue(OperatorUtils.covers("t.v", "t.v"));
    assertTrue(OperatorUtils.covers("*", "t.v"));
    assertTrue(OperatorUtils.covers("t.*", "t.v"));
    assertTrue(OperatorUtils.covers("t.*", "t.a.*"));
    assertTrue(OperatorUtils.covers("t.*.c", "t.a.*.c"));
    assertTrue(OperatorUtils.covers("max(t.*)", "max(t.v)"));
  }

  @Test
  public void testNameContainingAnotherNameIsNotCovered() {
    // 表名或列名是另一个名字的一部分
    assertFalse(OperatorUtils.covers("t.v", "mt.v"));
    assertFalse(OperatorUtils.covers("t.v", "t.value"));
    assertFalse(OperatorUtils.covers("t.*", "mt.v"));
    assertFalse(OperatorUtils.covers("t.*", "mt.*"));
    assertFalse(OperatorUtils.covers("t.v", "max(t.v)"));
  }

  @Test
  public void testColumnDoesNotCoverPattern() {
    assertFalse(OperatorUtils.covers("t.v", "t.*"));
    assertFalse(OperatorUtils.covers("t.a.*", "t.*"));
  }
}
