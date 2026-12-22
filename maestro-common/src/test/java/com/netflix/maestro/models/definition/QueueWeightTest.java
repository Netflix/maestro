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

import com.netflix.maestro.MaestroBaseTest;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import java.util.Set;
import org.junit.Before;
import org.junit.Test;

public class QueueWeightTest extends MaestroBaseTest {
  private Validator validator;

  @Before
  public void setup() {
    this.validator = Validation.buildDefaultValidatorFactory().getValidator();
  }

  @Test
  public void testRoundTripSerde() throws Exception {
    QueueWeight queueWeight =
        loadObject("fixtures/workflows/definition/sample-queue-weight.json", QueueWeight.class);
    assertEquals("demo-queue", queueWeight.queue());
    assertEquals(5, queueWeight.weight());
    assertEquals(0, validator.validate(queueWeight).size());
    assertEquals("{\"queue\":\"demo-queue\",\"weight\":5}", MAPPER.writeValueAsString(queueWeight));
    assertEquals(
        queueWeight, MAPPER.readValue(MAPPER.writeValueAsString(queueWeight), QueueWeight.class));
  }

  @Test
  public void testDefaultWeight() throws Exception {
    QueueWeight queueWeight = MAPPER.readValue("{\"queue\": \"demo-queue\"}", QueueWeight.class);
    assertEquals("demo-queue", queueWeight.queue());
    assertEquals(0, queueWeight.weight());
    assertEquals(0, validator.validate(queueWeight).size());
  }

  @Test
  public void testQueueRequired() throws Exception {
    QueueWeight queueWeight = MAPPER.readValue("{\"weight\": 5}", QueueWeight.class);
    Set<ConstraintViolation<QueueWeight>> violations = validator.validate(queueWeight);
    assertEquals(1, violations.size());
    ConstraintViolation<QueueWeight> violation = violations.iterator().next();
    assertEquals("queue", violation.getPropertyPath().toString());
    assertEquals("[maestro name] cannot be null or empty or blank spaces", violation.getMessage());
  }

  @Test
  public void testWeightLimits() {
    assertEquals(0, validator.validate(new QueueWeight("demo-queue", -10000)).size());
    assertEquals(0, validator.validate(new QueueWeight("demo-queue", 10000)).size());
  }

  @Test
  public void testWeightBelowMinLimit() {
    Set<ConstraintViolation<QueueWeight>> violations =
        validator.validate(new QueueWeight("demo-queue", -10001));
    assertEquals(1, violations.size());
    ConstraintViolation<QueueWeight> violation = violations.iterator().next();
    assertEquals("weight", violation.getPropertyPath().toString());
    assertEquals("must be greater than or equal to -10000", violation.getMessage());
  }

  @Test
  public void testWeightAboveMaxLimit() {
    Set<ConstraintViolation<QueueWeight>> violations =
        validator.validate(new QueueWeight("demo-queue", 10001));
    assertEquals(1, violations.size());
    ConstraintViolation<QueueWeight> violation = violations.iterator().next();
    assertEquals("weight", violation.getPropertyPath().toString());
    assertEquals("must be less than or equal to 10000", violation.getMessage());
  }
}
