/*
 * Copyright 2024 Netflix, Inc.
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
package com.netflix.maestro.models.definition;

import static org.junit.Assert.assertEquals;

import com.netflix.maestro.MaestroBaseTest;
import org.junit.Test;

public class PropertiesTest extends MaestroBaseTest {

  @Test
  public void testRoundTripSerde() throws Exception {
    Properties properties =
        loadObject("fixtures/workflows/definition/sample-properties.json", Properties.class);
    assertEquals(
        properties, MAPPER.readValue(MAPPER.writeValueAsString(properties), Properties.class));
  }

  @Test
  public void testMerge() throws Exception {
    Properties from =
        loadObject("fixtures/workflows/definition/sample-properties.json", Properties.class);
    Properties empty = new Properties();
    assertEquals(from, Properties.merge(from, null));

    Properties to = Properties.merge(from, empty);
    assertEquals(from, to);
  }

  @Test
  public void testPriority() throws Exception {
    Properties properties =
        loadObject("fixtures/workflows/definition/sample-properties.json", Properties.class);
    DefaultPriority loaded = (DefaultPriority) properties.getPriority();
    assertEquals("DEFAULT", loaded.getType());
    assertEquals(new QueueWeight("demo-queue", 5), loaded.getPermitOrdering().getWorkflow());
    assertEquals(
        new QueueWeight("demo-queue", 7), loaded.getPermitOrdering().getSteps().get("job1"));

    PermitOrdering ordering = new PermitOrdering();
    ordering.setWorkflow(new QueueWeight("another-queue", 0));
    DefaultPriority priority = new DefaultPriority();
    priority.setPermitOrdering(ordering);
    Properties change = new Properties();
    change.setPriority(priority);
    assertEquals(priority, Properties.merge(change, properties).getPriority());
    assertEquals(
        properties.getPriority(), Properties.merge(new Properties(), properties).getPriority());
  }
}
