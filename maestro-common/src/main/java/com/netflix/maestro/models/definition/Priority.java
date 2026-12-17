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
import com.netflix.maestro.validations.MaestroNameConstraint;
import lombok.Data;

/**
 * Priority of the steps waiting for tag permits. It can be set in the workflow properties for all
 * the steps of a workflow or in a step definition, which replaces the workflow one for that step.
 *
 * <p>Steps are only ranked against the steps in the same namespace. Within a namespace, a step with
 * a larger weight acquires tag permits first and steps with the same weight keep their arrival
 * order. Steps without a priority or in other namespaces keep their arrival order.
 */
@JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder(
    value = {"namespace", "weight"},
    alphabetic = true)
@Data
public class Priority {
  /** namespace is a free-form name and unrelated to the tag namespace. */
  @MaestroNameConstraint private String namespace;

  /** weight within the namespace and 0 by default. */
  private int weight;
}
