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

import com.netflix.maestro.MaestroBaseTest;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import java.util.Set;
import org.junit.Before;
import org.junit.Test;

public class PermitOrderingTest extends MaestroBaseTest {
  private Validator validator;

  @Before
  public void setup() {
    this.validator = Validation.buildDefaultValidatorFactory().getValidator();
  }

  @Test
  public void testRoundTripSerde() throws Exception {
    PermitOrdering ordering =
        loadObject(
            "fixtures/workflows/definition/sample-permit-ordering.json", PermitOrdering.class);
    assertEquals(new QueueWeight("demo-queue", 5), ordering.getWorkflow());
    assertEquals(2, ordering.getSteps().size());
    assertEquals(new QueueWeight("demo-queue", 7), ordering.getSteps().get("job1"));
    assertEquals(new QueueWeight("another-queue", 0), ordering.getSteps().get("job2"));
    assertEquals(0, validator.validate(ordering).size());
    assertEquals(
        ordering, MAPPER.readValue(MAPPER.writeValueAsString(ordering), PermitOrdering.class));
  }

  @Test
  public void testWorkflowOnly() throws Exception {
    PermitOrdering ordering =
        MAPPER.readValue(
            "{\"workflow\": {\"queue\": \"demo-queue\", \"weight\": 5}}", PermitOrdering.class);
    assertEquals(new QueueWeight("demo-queue", 5), ordering.getWorkflow());
    assertNull(ordering.getSteps());
    assertEquals(0, validator.validate(ordering).size());
    assertEquals(
        "{\"workflow\":{\"queue\":\"demo-queue\",\"weight\":5}}",
        MAPPER.writeValueAsString(ordering));
  }

  @Test
  public void testStepsOnly() throws Exception {
    PermitOrdering ordering =
        MAPPER.readValue(
            "{\"steps\": {\"job1\": {\"queue\": \"demo-queue\"}}}", PermitOrdering.class);
    assertNull(ordering.getWorkflow());
    assertEquals(new QueueWeight("demo-queue", 0), ordering.getSteps().get("job1"));
    assertEquals(0, validator.validate(ordering).size());
    assertEquals(
        "{\"steps\":{\"job1\":{\"queue\":\"demo-queue\",\"weight\":0}}}",
        MAPPER.writeValueAsString(ordering));
  }

  @Test
  public void testWorkflowQueueRequired() throws Exception {
    PermitOrdering ordering =
        MAPPER.readValue("{\"workflow\": {\"weight\": 5}}", PermitOrdering.class);
    Set<ConstraintViolation<PermitOrdering>> violations = validator.validate(ordering);
    assertEquals(1, violations.size());
    ConstraintViolation<PermitOrdering> violation = violations.iterator().next();
    assertEquals("workflow.queue", violation.getPropertyPath().toString());
    assertEquals("[maestro name] cannot be null or empty or blank spaces", violation.getMessage());
  }

  @Test
  public void testStepQueueRequired() throws Exception {
    PermitOrdering ordering =
        MAPPER.readValue("{\"steps\": {\"job1\": {\"weight\": 5}}}", PermitOrdering.class);
    Set<ConstraintViolation<PermitOrdering>> violations = validator.validate(ordering);
    assertEquals(1, violations.size());
    ConstraintViolation<PermitOrdering> violation = violations.iterator().next();
    assertEquals("steps[job1].queue", violation.getPropertyPath().toString());
    assertEquals("[maestro name] cannot be null or empty or blank spaces", violation.getMessage());
  }

  @Test
  public void testWorkflowWeightAboveMaxLimit() throws Exception {
    PermitOrdering ordering =
        MAPPER.readValue(
            "{\"workflow\": {\"queue\": \"demo-queue\", \"weight\": 10001}}", PermitOrdering.class);
    Set<ConstraintViolation<PermitOrdering>> violations = validator.validate(ordering);
    assertEquals(1, violations.size());
    ConstraintViolation<PermitOrdering> violation = violations.iterator().next();
    assertEquals("workflow.weight", violation.getPropertyPath().toString());
    assertEquals("must be less than or equal to 10000", violation.getMessage());
  }

  @Test
  public void testStepWeightBelowMinLimit() throws Exception {
    PermitOrdering ordering =
        MAPPER.readValue(
            "{\"steps\": {\"job1\": {\"queue\": \"demo-queue\", \"weight\": -10001}}}",
            PermitOrdering.class);
    Set<ConstraintViolation<PermitOrdering>> violations = validator.validate(ordering);
    assertEquals(1, violations.size());
    ConstraintViolation<PermitOrdering> violation = violations.iterator().next();
    assertEquals("steps[job1].weight", violation.getPropertyPath().toString());
    assertEquals("must be greater than or equal to -10000", violation.getMessage());
  }
}
