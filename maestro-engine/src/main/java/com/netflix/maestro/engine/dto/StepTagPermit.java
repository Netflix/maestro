/*
 * Copyright 2025 Netflix, Inc.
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
package com.netflix.maestro.engine.dto;

import com.netflix.maestro.models.definition.QueueWeight;
import com.netflix.maestro.models.timeline.TimelineActionEvent;
import java.util.UUID;

/**
 * A wrapper class to hold step tag permit information.
 *
 * @param uuid step uuid
 * @param seqNum step tag permit sequence number
 * @param status status of the tag permit acquisition
 * @param tags tags
 * @param limits tag permit limits
 * @param event timeline action event
 * @param priority step priority, null means the step is not ranked by priority
 * @param createTime step tag permit creation time in microseconds
 */
public record StepTagPermit(
    UUID uuid,
    long seqNum,
    int status,
    String[] tags,
    Integer[] limits,
    TimelineActionEvent event,
    QueueWeight priority,
    long createTime) {
  /** Return the same queued request at its new position after a swap. */
  public StepTagPermit withSeqNum(long position) {
    return new StepTagPermit(uuid, position, status, tags, limits, event, priority, createTime);
  }
}
