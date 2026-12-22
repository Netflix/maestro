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
package com.netflix.maestro.engine.dto;

/**
 * Locked permit rows before a swap, or their current state during recovery. Missing rows have
 * status -1 and sequence number 0.
 *
 * @param candidateStatus status of the step requesting permits
 * @param candidateSeqNum current position of that step
 * @param holderStatus status of the step holding the offered position
 * @param holderSeqNum current position of the holder
 * @param updated number of rows written by the swap
 */
public record TagPermitSwap(
    int candidateStatus, long candidateSeqNum, int holderStatus, long holderSeqNum, int updated) {}
