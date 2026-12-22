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

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.annotation.JsonNaming;
import jakarta.validation.Valid;
import java.util.Map;
import lombok.Data;

/**
 * Ordering of the steps of a workflow that wait for tag permits. It holds the queue and weight for
 * all the steps of the workflow and the ones for single steps, which replace the workflow one for
 * those steps.
 */
@JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder(
    value = {"workflow", "steps"},
    alphabetic = true)
@Data
public class PermitOrdering {
  /** queue and weight for all the steps of the workflow. */
  @Valid private QueueWeight workflow;

  /** queue and weight for single steps, keyed by step id. */
  private Map<String, @Valid QueueWeight> steps;
}
