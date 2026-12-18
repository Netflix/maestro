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

public class PriorityTest extends MaestroBaseTest {
  private Validator validator;

  @Before
  public void setup() {
    this.validator = Validation.buildDefaultValidatorFactory().getValidator();
  }

  @Test
  public void testRoundTripSerde() throws Exception {
    Priority priority =
        loadObject("fixtures/workflows/definition/sample-priority.json", Priority.class);
    assertEquals("demo-namespace", priority.getNamespace());
    assertEquals(5, priority.getWeight());
    assertEquals(0, validator.validate(priority).size());
    assertEquals(priority, MAPPER.readValue(MAPPER.writeValueAsString(priority), Priority.class));
  }

  @Test
  public void testDefaultWeight() throws Exception {
    Priority priority = MAPPER.readValue("{\"namespace\": \"demo-namespace\"}", Priority.class);
    assertEquals("demo-namespace", priority.getNamespace());
    assertEquals(0, priority.getWeight());
    assertEquals(0, validator.validate(priority).size());
  }

  @Test
  public void testNamespaceRequired() throws Exception {
    Priority priority = MAPPER.readValue("{\"weight\": 5}", Priority.class);
    Set<ConstraintViolation<Priority>> violations = validator.validate(priority);
    assertEquals(1, violations.size());
    ConstraintViolation<Priority> violation = violations.iterator().next();
    assertEquals("namespace", violation.getPropertyPath().toString());
    assertEquals("[maestro name] cannot be null or empty or blank spaces", violation.getMessage());
  }
}
