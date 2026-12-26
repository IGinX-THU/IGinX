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
package cn.edu.tsinghua.iginx.policy;

import static cn.edu.tsinghua.iginx.constant.GlobalConstant.KEY_MIN_VAL;

import cn.edu.tsinghua.iginx.conf.Constants;
import cn.edu.tsinghua.iginx.engine.shared.KeyRange;
import cn.edu.tsinghua.iginx.metadata.entity.KeyInterval;
import cn.edu.tsinghua.iginx.sql.statement.DataStatement;
import cn.edu.tsinghua.iginx.sql.statement.DeleteStatement;
import cn.edu.tsinghua.iginx.sql.statement.InsertStatement;
import cn.edu.tsinghua.iginx.sql.statement.StatementType;
import cn.edu.tsinghua.iginx.sql.statement.select.SelectStatement;
import cn.edu.tsinghua.iginx.sql.statement.select.UnarySelectStatement;
import java.util.*;

public class Utils {

  public static List<String> getPathListFromStatement(DataStatement statement) {
    switch (statement.getType()) {
      case SELECT:
        return new ArrayList<>(((SelectStatement) statement).getPathSet());
      case DELETE:
        return ((DeleteStatement) statement).getPaths();
      case INSERT:
        return ((InsertStatement) statement).getPaths();
      default:
        // TODO: case label. should we return empty list for other statements?
    }
    return Collections.emptyList();
  }

  public static List<String> getNonWildCardPaths(List<String> paths) {
    Set<String> beCutPaths = new TreeSet<>();
    for (String path : paths) {
      if (!path.contains(Constants.LEVEL_PLACEHOLDER)) {
        beCutPaths.add(path);
        continue;
      }
      String[] parts = path.split("\\" + Constants.LEVEL_SEPARATOR);
      if (parts.length == 0 || parts[0].equals(Constants.LEVEL_PLACEHOLDER)) {
        continue;
      }
      StringBuilder pathBuilder = new StringBuilder();
      for (String part : parts) {
        if (part.equals(Constants.LEVEL_PLACEHOLDER)) {
          break;
        }
        if (pathBuilder.length() != 0) {
          pathBuilder.append(Constants.LEVEL_SEPARATOR);
        }
        pathBuilder.append(part);
      }
      beCutPaths.add(pathBuilder.toString());
    }
    return new ArrayList<>(beCutPaths);
  }

  public static KeyInterval getKeyIntervalFromDataStatement(DataStatement statement) {
    StatementType type = statement.getType();
    switch (type) {
      case INSERT:
        InsertStatement insertStatement = (InsertStatement) statement;
        List<Long> keys = insertStatement.getKeys();
        long first = Collections.min(keys);
        long last = Collections.max(keys);
        if (first < KEY_MIN_VAL || last == Long.MAX_VALUE) {
          throw new IllegalArgumentException("Reserved key cannot be used for fragment routing");
        }
        return new KeyInterval(first, last + 1);
      case SELECT:
        UnarySelectStatement selectStatement = (UnarySelectStatement) statement;
        long start = selectStatement.getStartKey();
        return start < KEY_MIN_VAL || start == Long.MAX_VALUE
            ? KeyInterval.getDefaultKeyInterval()
            : new KeyInterval(start, selectStatement.getEndKey());
      case DELETE:
        DeleteStatement deleteStatement = (DeleteStatement) statement;
        List<KeyRange> keyRanges = deleteStatement.getKeyRanges();
        long startKey = Long.MAX_VALUE, endKey = Long.MIN_VALUE;
        for (KeyRange keyRange : keyRanges) {
          if (keyRange.getBeginKey() < startKey) {
            startKey = keyRange.getBeginKey();
          }
          if (keyRange.getEndKey() > endKey) {
            endKey = keyRange.getEndKey();
          }
        }
        startKey = startKey == Long.MAX_VALUE ? KEY_MIN_VAL : Math.max(KEY_MIN_VAL, startKey);
        endKey = endKey == Long.MIN_VALUE ? Long.MAX_VALUE : endKey;
        return new KeyInterval(startKey, endKey);
      default:
        return KeyInterval.getDefaultKeyInterval();
    }
  }

  /**
   * No further nonempty fragment fits when the proposed split reaches the exclusive upper bound.
   */
  public static long nextSplitKey(long lastKey, long disorderMarginSeconds) {
    try {
      long margin = Math.multiplyExact(Math.max(0, disorderMarginSeconds), 2000L);
      return Math.addExact(Math.incrementExact(lastKey), margin);
    } catch (ArithmeticException overflow) {
      return Long.MAX_VALUE;
    }
  }

  /** Periodic statistics can raise a known exclusive bound, but cannot prove absent writes. */
  public static boolean canSplitAt(
      long split, long observedEnd, long publishedEnd, boolean completeHistory) {
    return completeHistory
        && observedEnd != Long.MIN_VALUE
        && split >= Math.max(observedEnd, publishedEnd)
        && split < Long.MAX_VALUE;
  }
}
