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
package cn.edu.tsinghua.iginx.metadata.sync.protocol;

/** An uncertain result. Retry the identified round; do not create a replacement proposal. */
public class ProposalRetryException extends NetworkException {

  private final String category;
  private final String key;
  private final long createTime;

  public ProposalRetryException(String category, String key, long createTime, Throwable cause) {
    super(
        "Proposal result is unconfirmed; retry the original round: "
            + category
            + "/"
            + key
            + "/proposal_"
            + createTime,
        cause);
    this.category = category;
    this.key = key;
    this.createTime = createTime;
  }

  public String getCategory() {
    return category;
  }

  public String getKey() {
    return key;
  }

  public long getCreateTime() {
    return createTime;
  }
}
