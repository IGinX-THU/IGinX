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
package cn.edu.tsinghua.iginx.metadata.entity;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;

import cn.edu.tsinghua.iginx.utils.JsonUtils;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

/** What the record of a replica that missed writes costs in the metadata. */
public class StorageUnitStateTest {

  /** A replica unit exactly as the meta storage holds it today. */
  private static final String STORED =
      "{\"createdBy\":1,\"dummy\":false,\"id\":\"unit0000000002\",\"ifValid\":true,"
          + "\"initialStorageUnit\":true,\"master\":false,\"masterId\":\"unit0000000001\","
          + "\"storageEngineId\":2}";

  private static StorageUnitMeta replica() {
    StorageUnitMeta unit = new StorageUnitMeta("unit0000000002", 2, "unit0000000001", false);
    unit.setCreatedBy(1);
    return unit;
  }

  private static String json(StorageUnitMeta unit) {
    return new String(JsonUtils.toJson(unit), StandardCharsets.UTF_8);
  }

  private static StorageUnitMeta parse(String json) {
    return JsonUtils.fromJson(json.getBytes(StandardCharsets.UTF_8), StorageUnitMeta.class);
  }

  @Test
  public void unitThatMissedNothingIsStoredAsBefore() {
    assertEquals(STORED, json(replica()));
    StorageUnitMeta repaired = replica();
    repaired.setState(StorageUnitState.STALE);
    repaired.setState(StorageUnitState.SYNCED);
    assertEquals(STORED, json(repaired));
  }

  @Test
  public void unitStoredBeforeTheStateExistedIsSynced() {
    StorageUnitMeta unit = parse(STORED);
    assertEquals(StorageUnitState.SYNCED, unit.state());
    assertNull(unit.getState());
    assertEquals(STORED, json(unit));
  }

  @Test
  public void staleCostsSixteenBytesAndRepairingTwenty() {
    StorageUnitMeta unit = replica();
    unit.setState(StorageUnitState.STALE);
    assertEquals(STORED.length() + 16, json(unit).length());
    assertEquals(StorageUnitState.STALE, parse(json(unit)).state());
    unit.setState(StorageUnitState.REPAIRING);
    assertEquals(STORED.length() + 20, json(unit).length());
    assertEquals(StorageUnitState.REPAIRING, parse(json(unit)).state());
  }

  /** Nothing but the state itself is written: no helper leaks into the record as a field. */
  @Test
  public void recordHoldsNoOtherNewField() {
    StorageUnitMeta unit = replica();
    unit.setState(StorageUnitState.STALE);
    String expected = STORED.substring(0, STORED.length() - 1) + ",\"state\":\"STALE\"}";
    // the serializer sorts the fields by name
    assertEquals(sorted(expected), sorted(json(unit)));
    assertFalse(json(unit).contains("synced"));
  }

  private static String sorted(String json) {
    String[] fields = json.substring(1, json.length() - 1).split(",");
    java.util.Arrays.sort(fields);
    return String.join(",", fields);
  }
}
