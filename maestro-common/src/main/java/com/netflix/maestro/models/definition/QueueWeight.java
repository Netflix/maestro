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
import com.netflix.maestro.models.Constants;
import com.netflix.maestro.validations.MaestroNameConstraint;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;

/**
 * Queue and weight ordering a step that waits for tag permits.
 *
 * <p>Steps are only ordered against the steps in the same queue. Within a queue, a step with a
 * larger weight acquires tag permits first and steps with the same weight keep their arrival order.
 * Steps without a queue or in other queues keep their arrival order.
 *
 * @param queue a free-form name. It has no capacity: its steps keep their positions among all the
 *     waiting steps and the queue only decides which of them goes first.
 * @param weight weight within the queue and 0 by default. It can be negative to order a step after
 *     the steps with the default weight.
 */
@JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder(
    value = {"queue", "weight"},
    alphabetic = true)
public record QueueWeight(
    @MaestroNameConstraint String queue,
    @Min(Constants.QUEUE_WEIGHT_MIN_LIMIT) @Max(Constants.QUEUE_WEIGHT_MAX_LIMIT) int weight) {}
