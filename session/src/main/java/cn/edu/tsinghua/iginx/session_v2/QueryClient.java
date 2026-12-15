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

import cn.edu.tsinghua.iginx.session_v2.exception.IginXException;
import cn.edu.tsinghua.iginx.session_v2.query.IginXRecord;
import cn.edu.tsinghua.iginx.session_v2.query.IginXTable;
import cn.edu.tsinghua.iginx.session_v2.query.Query;
import java.util.List;
import java.util.function.Consumer;

public interface QueryClient {

  IginXTable query(final Query query) throws IginXException;

  <M> List<M> query(final Query query, final Class<M> measurementType) throws IginXException;

  /**
   * Not implemented yet: always throws {@link UnsupportedOperationException}. Use {@code
   * cn.edu.tsinghua.iginx.session.Session#executeSql(String)} to run SQL for now.
   */
  IginXTable query(final String query) throws IginXException;

  void query(final Query query, final Consumer<IginXRecord> onNext) throws IginXException;

  /**
   * Not implemented yet: always throws {@link UnsupportedOperationException}. Use {@code
   * cn.edu.tsinghua.iginx.session.Session#executeSql(String)} to run SQL for now.
   */
  void query(final String query, final Consumer<IginXRecord> onNext) throws IginXException;

  /**
   * Not implemented yet: always throws {@link UnsupportedOperationException}. Use {@code
   * cn.edu.tsinghua.iginx.session.Session#executeSql(String)} to run SQL for now.
   */
  <M> List<M> query(final String query, final Class<M> measurementType) throws IginXException;

  /**
   * Not implemented yet: always throws {@link UnsupportedOperationException}. Use {@code
   * cn.edu.tsinghua.iginx.session.Session#executeSql(String)} to run SQL for now.
   */
  <M> void query(final String query, final Class<M> measurementType, final Consumer<M> onNext)
      throws IginXException;

  <M> void query(final Query query, final Class<M> measurementType, final Consumer<M> onNext)
      throws IginXException;
}
