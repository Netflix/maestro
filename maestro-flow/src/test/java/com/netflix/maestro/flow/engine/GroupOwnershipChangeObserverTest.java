/*
 * Copyright 2025 Netflix, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
 * an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations under the License.
 */
package com.netflix.maestro.flow.engine;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.List;
import org.junit.Test;

public class GroupOwnershipChangeObserverTest {

  @Test
  public void testOnGroupLostIsNoOpByDefault() {
    List<Long> claimedGroupIds = new ArrayList<>();
    GroupOwnershipChangeObserver observer = claimedGroupIds::add;

    observer.onGroupLost(1);
    assertTrue(claimedGroupIds.isEmpty());

    observer.onGroupClaimed(2);
    assertEquals(List.of(2L), claimedGroupIds);
  }

  @Test
  public void testOnGroupLostCanBeOverridden() {
    List<Long> claimedGroupIds = new ArrayList<>();
    List<Long> lostGroupIds = new ArrayList<>();
    GroupOwnershipChangeObserver observer =
        new GroupOwnershipChangeObserver() {
          @Override
          public void onGroupClaimed(long claimedGroupId) {
            claimedGroupIds.add(claimedGroupId);
          }

          @Override
          public void onGroupLost(long lostGroupId) {
            lostGroupIds.add(lostGroupId);
          }
        };

    observer.onGroupClaimed(1);
    observer.onGroupClaimed(2);
    observer.onGroupLost(1);

    assertEquals(List.of(1L, 2L), claimedGroupIds);
    assertEquals(List.of(1L), lostGroupIds);
  }
}
