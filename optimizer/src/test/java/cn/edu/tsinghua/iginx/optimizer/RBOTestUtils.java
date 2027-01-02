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
package cn.edu.tsinghua.iginx.optimizer;

import cn.edu.tsinghua.iginx.logical.optimizer.rules.Rule;
import cn.edu.tsinghua.iginx.logical.optimizer.rules.RuleCollection;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class RBOTestUtils {

  private static final RuleCollection ruleCollection = RuleCollection.INSTANCE;

  /**
   * 只启用给定规则，禁止其他规则。配置文件可能没有启用给定规则，所以要先启用它
   *
   * @param ruleNames 给定规则名列表
   * @return 被禁止的规则名列表
   */
  public static List<String> banRuleExceptGivenRule(List<String> ruleNames) {
    ruleCollection.unbanRulesByName(ruleNames);
    List<String> bannedRules = new ArrayList<>();
    for (Rule rule : ruleCollection) {
      if (!ruleNames.contains(rule.getRuleName())) {
        bannedRules.add(rule.getRuleName());
      }
    }
    ruleCollection.banRulesByName(bannedRules);
    return bannedRules;
  }

  /**
   * 只启用给定规则，禁止其他规则。配置文件可能没有启用给定规则，所以要先启用它
   *
   * @param ruleName 给定规则名
   * @return 被禁止的规则名列表
   */
  public static List<String> banRuleExceptGivenRule(String ruleName) {
    return banRuleExceptGivenRule(Collections.singletonList(ruleName));
  }
}
