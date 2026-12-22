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
package com.netflix.maestro.models.definition;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import com.fasterxml.jackson.annotation.JsonTypeName;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.annotation.JsonNaming;
import com.netflix.maestro.MaestroBaseTest;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import java.util.Set;
import lombok.Data;
import org.junit.Before;
import org.junit.Test;

public class DefaultPriorityTest extends MaestroBaseTest {
  private Validator validator;

  /** Priority of a deployment with its own JSON type name. */
  @Data
  @JsonTypeName("CUSTOM")
  @JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
  private static class CustomPriority implements Priority {
    private PermitOrdering permitOrdering;
    private String label;

    @Override
    public String getType() {
      return "CUSTOM";
    }
  }

  @Before
  public void setup() {
    this.validator = Validation.buildDefaultValidatorFactory().getValidator();
  }

  @Test
  public void testRoundTripSerde() throws Exception {
    Priority loaded =
        loadObject("fixtures/workflows/definition/sample-priority.json", Priority.class);
    assertTrue(loaded instanceof DefaultPriority);
    assertEquals("DEFAULT", loaded.getType());
    PermitOrdering ordering = loaded.getPermitOrdering();
    assertEquals(new QueueWeight("demo-queue", 5), ordering.getWorkflow());
    assertEquals(2, ordering.getSteps().size());
    assertEquals(new QueueWeight("demo-queue", 7), ordering.getSteps().get("job1"));
    assertEquals(new QueueWeight("another-queue", 0), ordering.getSteps().get("job2"));
    assertEquals(0, validator.validate(loaded).size());
    assertEquals(loaded, MAPPER.readValue(MAPPER.writeValueAsString(loaded), Priority.class));
  }

  @Test
  public void testSerialization() throws Exception {
    PermitOrdering ordering = new PermitOrdering();
    ordering.setWorkflow(new QueueWeight("demo-queue", 5));
    DefaultPriority priority = new DefaultPriority();
    priority.setPermitOrdering(ordering);
    assertEquals(
        "{\"type\":\"DEFAULT\",\"permit_ordering\":{\"workflow\":{\"queue\":\"demo-queue\",\"weight\":5}}}",
        MAPPER.writeValueAsString(priority));
  }

  @Test
  public void testWithDefaultType() throws Exception {
    Priority priority =
        MAPPER.readValue(
            "{\"type\": \"DEFAULT\", \"permit_ordering\":"
                + " {\"workflow\": {\"queue\": \"demo-queue\", \"weight\": 5}}}",
            Priority.class);
    assertTrue(priority instanceof DefaultPriority);
    assertEquals(new QueueWeight("demo-queue", 5), priority.getPermitOrdering().getWorkflow());
    assertNull(priority.getPermitOrdering().getSteps());
  }

  @Test
  public void testWithoutPermitOrdering() throws Exception {
    Priority priority = MAPPER.readValue("{}", Priority.class);
    assertTrue(priority instanceof DefaultPriority);
    assertNull(priority.getPermitOrdering());
    assertEquals(0, validator.validate(priority).size());
    assertEquals("{\"type\":\"DEFAULT\"}", MAPPER.writeValueAsString(priority));
  }

  @Test
  public void testWithUnregisteredType() throws Exception {
    Priority priority =
        MAPPER.readValue(
            "{\"type\": \"UNREGISTERED\", \"permit_ordering\":"
                + " {\"workflow\": {\"queue\": \"demo-queue\", \"weight\": 5}}}",
            Priority.class);
    assertTrue(priority instanceof DefaultPriority);
    assertEquals("DEFAULT", priority.getType());
    assertEquals(new QueueWeight("demo-queue", 5), priority.getPermitOrdering().getWorkflow());
  }

  @Test
  public void testStepQueueRequired() throws Exception {
    Priority priority =
        MAPPER.readValue(
            "{\"permit_ordering\": {\"workflow\": {\"queue\": \"demo-queue\"},"
                + " \"steps\": {\"job1\": {\"weight\": 5}}}}",
            Priority.class);
    Set<ConstraintViolation<Priority>> violations = validator.validate(priority);
    assertEquals(1, violations.size());
    ConstraintViolation<Priority> violation = violations.iterator().next();
    assertEquals("permitOrdering.steps[job1].queue", violation.getPropertyPath().toString());
    assertEquals("[maestro name] cannot be null or empty or blank spaces", violation.getMessage());
  }

  @Test
  public void testRegisteredSubtype() throws Exception {
    ObjectMapper mapper = MAPPER.copy();
    mapper.registerSubtypes(CustomPriority.class);
    Priority priority =
        mapper.readValue(
            "{\"type\": \"CUSTOM\", \"permit_ordering\":"
                + " {\"workflow\": {\"queue\": \"demo-queue\", \"weight\": 3}},"
                + " \"label\": \"demo\"}",
            Priority.class);
    assertTrue(priority instanceof CustomPriority);
    assertEquals("CUSTOM", priority.getType());
    assertEquals("demo", ((CustomPriority) priority).getLabel());
    assertEquals(new QueueWeight("demo-queue", 3), priority.getPermitOrdering().getWorkflow());
    assertEquals(priority, mapper.readValue(mapper.writeValueAsString(priority), Priority.class));

    // the default priority are still read by the same mapper
    assertTrue(
        mapper.readValue(
                "{\"permit_ordering\": {\"workflow\": {\"queue\": \"demo-queue\"}}}",
                Priority.class)
            instanceof DefaultPriority);
  }
}
