/*
 * Copyright 2026 Netflix, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
 * an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations under the License.
 */
package com.netflix.maestro.models.instance;

import static org.junit.Assert.assertEquals;

import com.netflix.maestro.MaestroBaseTest;
import com.netflix.maestro.models.definition.PropertiesSnapshot;
import org.junit.Test;

public class RunPropertiesTest extends MaestroBaseTest {
  @Test
  public void testRoundTripSerde() throws Exception {
    RunProperties runProperties =
        loadObject("fixtures/instances/sample-run-properties.json", RunProperties.class);
    assertEquals(12345L, runProperties.getCreateTime().longValue());
    assertEquals("demo", runProperties.getOwner().getName());
    assertEquals(20L, runProperties.getStepConcurrency().longValue());
    assertEquals("demo-namespace", runProperties.getPriority().getNamespace());
    assertEquals(5, runProperties.getPriority().getWeight());
    assertEquals(
        runProperties,
        MAPPER.readValue(MAPPER.writeValueAsString(runProperties), RunProperties.class));
  }

  @Test
  public void testFrom() throws Exception {
    PropertiesSnapshot snapshot =
        loadObject(
            "fixtures/workflows/definition/sample-properties.json", PropertiesSnapshot.class);
    RunProperties runProperties = RunProperties.from(snapshot);
    assertEquals("demo", runProperties.getOwner().getName());
    assertEquals(snapshot.getStepConcurrency(), runProperties.getStepConcurrency());
    assertEquals("demo-namespace", runProperties.getPriority().getNamespace());
    assertEquals(5, runProperties.getPriority().getWeight());
    assertEquals(snapshot.getAlerting(), runProperties.getAlerting());
    assertEquals(snapshot.getTags(), runProperties.getTags());
  }
}
