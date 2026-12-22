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
package com.netflix.maestro.engine.tasks;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.netflix.maestro.engine.MaestroEngineBaseTest;
import com.netflix.maestro.engine.dao.MaestroTagPermitDao;
import com.netflix.maestro.engine.dto.StepTagPermit;
import com.netflix.maestro.engine.dto.StepUuidSeq;
import com.netflix.maestro.engine.dto.TagPermitSwap;
import com.netflix.maestro.engine.properties.TagPermitTaskProperties;
import com.netflix.maestro.flow.models.Flow;
import com.netflix.maestro.flow.models.Task;
import com.netflix.maestro.models.Constants;
import com.netflix.maestro.models.definition.QueueWeight;
import com.netflix.maestro.models.definition.User;
import com.netflix.maestro.models.tagpermits.TagPermit;
import com.netflix.maestro.models.timeline.TimelineActionEvent;
import com.netflix.maestro.queue.MaestroQueueSystem;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.Before;
import org.junit.Test;
import org.mockito.InOrder;
import org.mockito.Mock;

public class MaestroTagPermitTaskTest extends MaestroEngineBaseTest {
  @Mock private MaestroTagPermitDao tagPermitDao;
  @Mock private TagPermitTaskProperties properties;
  @Mock private MaestroQueueSystem queueSystem;
  @Mock private Flow flow;
  @Mock private Task task;

  private MaestroTagPermitTask tagPermitTask;

  @Before
  public void setUp() {
    when(properties.getBatchSize()).thenReturn(2);
    when(properties.getScanInterval()).thenReturn(5000L);
    when(properties.getCleanUpInterval()).thenReturn(30000L);

    tagPermitTask = new MaestroTagPermitTask(tagPermitDao, properties, queueSystem, metricRepo);

    Map<String, Object> outputData = new HashMap<>();
    when(task.getOutputData()).thenReturn(outputData);
    when(task.getCode()).thenReturn(0);
  }

  @Test
  public void testStartLoadTagPermitsAndStepTagPermits() {
    List<TagPermit> tagPermits =
        List.of(new TagPermit("tag1", 5, null, null), new TagPermit("tag2", 3, null, null));
    when(tagPermitDao.getSyncedTagPermits(anyString(), anyInt()))
        .thenReturn(tagPermits)
        .thenReturn(List.of());

    List<StepTagPermit> stepTagPermits =
        List.of(
            new StepTagPermit(
                UUID.randomUUID(),
                1L,
                MaestroTagPermitTask.ACQUIRED_STATUS_CODE,
                new String[] {"tag1"},
                null,
                null,
                null,
                0L),
            new StepTagPermit(
                UUID.randomUUID(),
                2L,
                6,
                new String[] {"tag2"},
                new Integer[] {3},
                null,
                null,
                0L));
    when(tagPermitDao.loadStepTagPermits(any(), anyInt()))
        .thenReturn(stepTagPermits)
        .thenReturn(List.of());

    tagPermitTask.start(flow, task);

    verify(tagPermitDao, times(2)).getSyncedTagPermits(anyString(), anyInt());
    verify(tagPermitDao, times(1)).getSyncedTagPermits("", 2);
    verify(tagPermitDao, times(1)).getSyncedTagPermits("tag2", 2);
    verify(tagPermitDao, times(2)).loadStepTagPermits(any(), anyInt());
    assertNotNull(task.getOutputData().get(Constants.STEP_RUNTIME_SUMMARY_FIELD));
  }

  private void testActionCode(int code, int num1, int num2, int num3, int num4) {
    tagPermitTask.start(flow, task);
    when(task.getCode()).thenReturn(code);

    when(tagPermitDao.markAndLoadTagPermits(anyInt())).thenReturn(Collections.emptyList());
    when(tagPermitDao.markAndLoadStepTagPermits(anyLong(), anyInt()))
        .thenReturn(Collections.emptyList());
    when(tagPermitDao.removeTagPermits(anyInt()))
        .thenReturn(Arrays.asList("tag1", "tag2"))
        .thenReturn(Collections.emptyList());
    when(tagPermitDao.removeReleasedStepTagPermits(anyInt()))
        .thenReturn(
            Arrays.asList(
                new StepUuidSeq(UUID.randomUUID(), 1), new StepUuidSeq(UUID.randomUUID(), 2)))
        .thenReturn(Collections.emptyList());
    when(properties.getCleanUpInterval()).thenReturn(Long.MAX_VALUE);

    boolean result = tagPermitTask.execute(flow, task);

    assertFalse(result);
    verify(tagPermitDao, times(num1)).markAndLoadTagPermits(anyInt());
    verify(tagPermitDao, times(num2)).markAndLoadStepTagPermits(anyLong(), anyInt());
    verify(tagPermitDao, times(num3)).removeTagPermits(anyInt());
    verify(tagPermitDao, times(num4)).removeReleasedStepTagPermits(anyInt());
    verify(task).setStartDelayInMillis(5000L);
  }

  @Test
  public void testExecuteDefaultActionCode() {
    testActionCode(MaestroTagPermitTask.DEFAULT_ACTION_CODE, 1, 1, 0, 0);
  }

  @Test
  public void testExecuteTagPermitChangeCode() {
    testActionCode(MaestroTagPermitTask.TAG_PERMIT_CHANGE_CODE, 1, 0, 0, 0);
  }

  @Test
  public void testExecuteStepTagPermitChangeCode() {
    testActionCode(MaestroTagPermitTask.STEP_TAG_PERMIT_CHANGE_CODE, 0, 1, 0, 0);
  }

  @Test
  public void testExecuteTagPermitDeleteCode() {
    testActionCode(MaestroTagPermitTask.TAG_PERMIT_DELETE_CODE, 0, 0, 2, 0);
  }

  @Test
  public void testExecuteStepTagPermitDeleteCode() {
    testActionCode(MaestroTagPermitTask.STEP_TAG_PERMIT_DELETE_CODE, 0, 0, 0, 2);
  }

  @Test
  public void testTagPermitAssignmentWithAvailablePermits() {
    List<TagPermit> tagPermits = List.of(new TagPermit("tag1", 2, null, null));
    when(tagPermitDao.getSyncedTagPermits(anyString(), anyInt())).thenReturn(tagPermits);

    UUID stepUuid = UUID.randomUUID();
    List<StepTagPermit> stepTagPermits =
        List.of(
            new StepTagPermit(
                stepUuid,
                1L,
                6, // queued status
                new String[] {"tag1"},
                new Integer[] {2},
                TimelineActionEvent.builder()
                    .action("test")
                    .author(User.builder().name("test-user").build())
                    .message("test-message")
                    .info(123L)
                    .build(),
                null,
                0L));
    when(tagPermitDao.loadStepTagPermits(any(), anyInt()))
        .thenReturn(stepTagPermits)
        .thenReturn(Collections.emptyList());

    tagPermitTask.start(flow, task);
    tagPermitTask.execute(flow, task);

    verify(tagPermitDao, times(1)).markStepTagPermitAcquired(stepUuid);
    verify(queueSystem, times(0)).notify(any());

    when(tagPermitDao.markStepTagPermitAcquired(any())).thenReturn(true);
    tagPermitTask.execute(flow, task);
    verify(tagPermitDao, times(2)).markStepTagPermitAcquired(stepUuid);
    verify(queueSystem, times(1)).notify(any());
  }

  @Test
  public void testTagPermitAssignmentWithLimitReached() {
    List<TagPermit> tagPermits = List.of(new TagPermit("tag1", 1, null, null));
    when(tagPermitDao.getSyncedTagPermits(anyString(), anyInt())).thenReturn(tagPermits);

    UUID acquiredUuid = UUID.randomUUID();
    UUID queuedUuid = UUID.randomUUID();
    List<StepTagPermit> stepTagPermits =
        Arrays.asList(
            new StepTagPermit(
                acquiredUuid,
                1L,
                MaestroTagPermitTask.ACQUIRED_STATUS_CODE,
                new String[] {"tag1"},
                null,
                null,
                null,
                0L),
            new StepTagPermit(
                queuedUuid,
                2L,
                6, // queued status
                new String[] {"tag1"},
                new Integer[] {1},
                null,
                null,
                0L));
    when(tagPermitDao.loadStepTagPermits(any(), anyInt()))
        .thenReturn(stepTagPermits)
        .thenReturn(Collections.emptyList());

    tagPermitTask.start(flow, task);
    tagPermitTask.execute(flow, task);

    verify(tagPermitDao, never()).markStepTagPermitAcquired(queuedUuid);
  }

  @Test
  public void testCleanupIntervalTriggered() {
    tagPermitTask.start(flow, task);
    when(tagPermitDao.removeTagPermits(anyInt())).thenReturn(Collections.emptyList());
    when(tagPermitDao.removeReleasedStepTagPermits(anyInt())).thenReturn(Collections.emptyList());

    tagPermitTask.execute(flow, task);

    verify(tagPermitDao, times(1)).removeTagPermits(anyInt());
    verify(tagPermitDao, times(1)).removeReleasedStepTagPermits(anyInt());
  }

  private StepTagPermit queuedStep(
      UUID uuid, long seqNum, String queue, int weight, String... tags) {
    QueueWeight priority = queue == null ? null : new QueueWeight(queue, weight);
    return new StepTagPermit(
        uuid,
        seqNum,
        6, // queued status
        tags,
        new Integer[tags.length],
        TimelineActionEvent.builder()
            .action("test")
            .author(User.create("tester"))
            .message("test-message")
            .info(123L)
            .build(),
        priority,
        seqNum); // created in the order of seq num
  }

  private void startWith(List<TagPermit> tagPermits, List<StepTagPermit> stepTagPermits) {
    when(tagPermitDao.getSyncedTagPermits(anyString(), anyInt()))
        .thenReturn(tagPermits)
        .thenReturn(List.of());
    when(tagPermitDao.loadStepTagPermits(any(), anyInt()))
        .thenReturn(stepTagPermits)
        .thenReturn(List.of());
    tagPermitTask.start(flow, task);
  }

  private void acquireAll() {
    when(tagPermitDao.markStepTagPermitAcquired(any())).thenReturn(true);
    when(tagPermitDao.markStepTagPermitAcquiredAndSwapped(any(), anyLong(), any(), anyLong()))
        .thenAnswer(call -> new TagPermitSwap(6, call.getArgument(1), 6, call.getArgument(3), 2));
  }

  @Test
  public void testAssignByWeightThenArrivalWithinQueue() {
    UUID t1 = UUID.randomUUID();
    UUID t2 = UUID.randomUUID();
    UUID t3 = UUID.randomUUID();
    UUID t4 = UUID.randomUUID();
    UUID t5 = UUID.randomUUID();
    startWith(
        List.of(new TagPermit("tag1", 3, null, null)),
        List.of(
            queuedStep(t1, 1L, "queue1", 0, "tag1"),
            queuedStep(t2, 2L, "queue1", 0, "tag1"),
            queuedStep(t3, 3L, "queue1", 3, "tag1"),
            queuedStep(t4, 4L, "queue1", 2, "tag1"),
            queuedStep(t5, 5L, "queue1", 0, "tag1")));
    acquireAll();

    tagPermitTask.execute(flow, task);

    // t3 takes the position of t1, t4 takes the position of t2, then t1 takes the third position
    InOrder inOrder = inOrder(tagPermitDao);
    inOrder.verify(tagPermitDao).markStepTagPermitAcquiredAndSwapped(t3, 3L, t1, 1L);
    inOrder.verify(tagPermitDao).markStepTagPermitAcquiredAndSwapped(t4, 4L, t2, 2L);
    inOrder.verify(tagPermitDao).markStepTagPermitAcquired(t1);
    verify(tagPermitDao, times(2))
        .markStepTagPermitAcquiredAndSwapped(any(), anyLong(), any(), anyLong());
    verify(tagPermitDao, times(1)).markStepTagPermitAcquired(any());
    verify(queueSystem, times(3)).notify(any());
  }

  @Test
  public void testLastPermitOfSharedTagKeepsArrivalOrder() {
    UUID t0 = UUID.randomUUID();
    UUID t1 = UUID.randomUUID();
    UUID t2 = UUID.randomUUID();
    UUID t3 = UUID.randomUUID();
    startWith(
        List.of(new TagPermit("tag1", 5, null, null), new TagPermit("tag2", 1, null, null)),
        List.of(
            queuedStep(t0, 1L, null, 0, "tag2"),
            queuedStep(t1, 2L, "queue1", 0, "tag1", "tag2"),
            queuedStep(t2, 3L, null, 0, "tag2"),
            queuedStep(t3, 4L, "queue1", 3, "tag1", "tag2")));
    acquireAll();

    tagPermitTask.execute(flow, task);

    // t0 arrives before the first position of ns1, so the weight of t3 does not pass it
    verify(tagPermitDao, times(1)).markStepTagPermitAcquired(t0);
    verify(tagPermitDao, times(1)).markStepTagPermitAcquired(any());
    verify(tagPermitDao, never())
        .markStepTagPermitAcquiredAndSwapped(any(), anyLong(), any(), anyLong());
    verify(queueSystem, times(1)).notify(any());
  }

  @Test
  public void testWeightOnlyMovesWithinPositionsOfQueue() {
    UUID t0 = UUID.randomUUID();
    UUID t1 = UUID.randomUUID();
    UUID t2 = UUID.randomUUID();
    UUID t3 = UUID.randomUUID();
    startWith(
        List.of(new TagPermit("tag1", 5, null, null), new TagPermit("tag2", 2, null, null)),
        List.of(
            queuedStep(t0, 1L, null, 0, "tag2"),
            queuedStep(t1, 2L, "queue1", 0, "tag1", "tag2"),
            queuedStep(t2, 3L, null, 0, "tag2"),
            queuedStep(t3, 4L, "queue1", 3, "tag1", "tag2")));
    acquireAll();

    tagPermitTask.execute(flow, task);

    // t0 keeps the first position, then t3 takes the position of t1 ahead of t2
    InOrder inOrder = inOrder(tagPermitDao);
    inOrder.verify(tagPermitDao).markStepTagPermitAcquired(t0);
    inOrder.verify(tagPermitDao).markStepTagPermitAcquiredAndSwapped(t3, 4L, t1, 2L);
    verify(tagPermitDao, times(1)).markStepTagPermitAcquired(any());
    verify(tagPermitDao, times(1))
        .markStepTagPermitAcquiredAndSwapped(any(), anyLong(), any(), anyLong());
    verify(queueSystem, times(2)).notify(any());
  }

  @Test
  public void testQueuesAreRankedIndependently() {
    UUID a1 = UUID.randomUUID();
    UUID b1 = UUID.randomUUID();
    UUID a2 = UUID.randomUUID();
    startWith(
        List.of(new TagPermit("tag1", 1, null, null)),
        List.of(
            queuedStep(a1, 1L, "queue1", 1, "tag1"),
            queuedStep(b1, 2L, "queue2", 9, "tag1"),
            queuedStep(a2, 3L, "queue1", 5, "tag1")));
    acquireAll();

    tagPermitTask.execute(flow, task);

    // the first position belongs to ns1, so b1 of ns2 does not take it with a larger weight
    verify(tagPermitDao, times(1)).markStepTagPermitAcquiredAndSwapped(a2, 3L, a1, 1L);
    verify(tagPermitDao, times(1))
        .markStepTagPermitAcquiredAndSwapped(any(), anyLong(), any(), anyLong());
    verify(tagPermitDao, never()).markStepTagPermitAcquired(any());
    verify(queueSystem, times(1)).notify(any());
  }

  @Test
  public void testSameWeightKeepsArrivalOrderAfterSwap() {
    UUID t1 = UUID.randomUUID();
    UUID t2 = UUID.randomUUID();
    UUID t3 = UUID.randomUUID();
    startWith(
        List.of(new TagPermit("tag1", 1, null, null)),
        List.of(
            queuedStep(t1, 1L, "queue1", 0, "tag1"),
            queuedStep(t2, 2L, "queue1", 0, "tag1"),
            queuedStep(t3, 3L, "queue1", 3, "tag1")));
    acquireAll();

    tagPermitTask.execute(flow, task);
    verify(tagPermitDao, times(1)).markStepTagPermitAcquiredAndSwapped(t3, 3L, t1, 1L);

    // t3 is released with the seq num it acquired with
    when(task.getCode()).thenReturn(MaestroTagPermitTask.STEP_TAG_PERMIT_DELETE_CODE);
    when(tagPermitDao.removeReleasedStepTagPermits(anyInt()))
        .thenReturn(List.of(new StepUuidSeq(t3, 1L)))
        .thenReturn(List.of());
    tagPermitTask.execute(flow, task);

    // t1 is moved to seq num 3 but still acquires ahead of t2 as it arrives first
    verify(tagPermitDao, times(1)).markStepTagPermitAcquiredAndSwapped(t1, 3L, t2, 2L);
    verify(tagPermitDao, times(2))
        .markStepTagPermitAcquiredAndSwapped(any(), anyLong(), any(), anyLong());
    verify(tagPermitDao, never()).markStepTagPermitAcquired(any());
    verify(queueSystem, times(2)).notify(any());
  }

  @Test
  public void testReleasedHolderRetainsCandidateForNextPosition() {
    UUID first = UUID.randomUUID();
    UUID second = UUID.randomUUID();
    UUID high = UUID.randomUUID();
    startWith(
        List.of(new TagPermit("x", 1, null, null)),
        List.of(
            queuedStep(first, 1, "A", 0, "x"),
            queuedStep(second, 2, "A", 1, "x"),
            queuedStep(high, 3, "A", 2, "x")));
    when(tagPermitDao.markStepTagPermitAcquiredAndSwapped(high, 3, first, 1))
        .thenReturn(new TagPermitSwap(6, 3, 1, 1, 0));
    when(tagPermitDao.markStepTagPermitAcquiredAndSwapped(high, 3, second, 2))
        .thenReturn(new TagPermitSwap(6, 3, 6, 2, 2));
    tagPermitTask.execute(flow, task);
    verify(tagPermitDao).markStepTagPermitAcquiredAndSwapped(high, 3, second, 2);
    verify(tagPermitDao, never()).markStepTagPermitAcquired(any());
    verify(queueSystem).notify(any());
    when(task.getCode()).thenReturn(MaestroTagPermitTask.STEP_TAG_PERMIT_DELETE_CODE);
    when(tagPermitDao.removeReleasedStepTagPermits(anyInt()))
        .thenReturn(List.of(new StepUuidSeq(first, 1), new StepUuidSeq(high, 2)))
        .thenReturn(List.of());
    when(tagPermitDao.markStepTagPermitAcquired(second)).thenReturn(true);
    tagPermitTask.execute(flow, task);
    verify(tagPermitDao).markStepTagPermitAcquired(second);
  }

  @Test
  public void testMissingCandidateRetriesSamePosition() {
    UUID first = UUID.randomUUID();
    UUID high = UUID.randomUUID();
    UUID next = UUID.randomUUID();
    startWith(
        List.of(new TagPermit("x", 1, null, null)),
        List.of(
            queuedStep(first, 1, "A", 0, "x"),
            queuedStep(high, 2, "A", 9, "x"),
            queuedStep(next, 3, "A", 2, "x")));
    when(tagPermitDao.markStepTagPermitAcquiredAndSwapped(high, 2, first, 1))
        .thenReturn(new TagPermitSwap(-1, 0, 6, 1, 0));
    when(tagPermitDao.markStepTagPermitAcquiredAndSwapped(next, 3, first, 1))
        .thenReturn(new TagPermitSwap(6, 3, 6, 1, 2));
    tagPermitTask.execute(flow, task);
    verify(tagPermitDao).markStepTagPermitAcquiredAndSwapped(next, 3, first, 1);
    verify(tagPermitDao, never()).markStepTagPermitAcquired(any());
    verify(queueSystem).notify(any());
  }

  @Test
  public void testBothReleasedAreSkippedInBothIndexes() {
    UUID first = UUID.randomUUID();
    UUID high = UUID.randomUUID();
    UUID next = UUID.randomUUID();
    startWith(
        List.of(),
        List.of(
            queuedStep(first, 1, "A", 0, "x"),
            queuedStep(high, 2, "A", 9, "x"),
            queuedStep(next, 3, "A", 2, "x")));
    when(tagPermitDao.markStepTagPermitAcquiredAndSwapped(high, 2, first, 1))
        .thenReturn(new TagPermitSwap(1, 2, 1, 1, 0));
    when(tagPermitDao.markStepTagPermitAcquired(next)).thenReturn(true);
    tagPermitTask.execute(flow, task);
    tagPermitTask.execute(flow, task);
    verify(tagPermitDao).markStepTagPermitAcquiredAndSwapped(any(), anyLong(), any(), anyLong());
    verify(tagPermitDao).markStepTagPermitAcquired(next);
    verify(queueSystem).notify(any());
  }

  @Test
  public void testTwoSwapsNotAppliedInOnePass() {
    UUID t1 = UUID.randomUUID();
    UUID t2 = UUID.randomUUID();
    UUID t3 = UUID.randomUUID();
    UUID t4 = UUID.randomUUID();
    startWith(
        List.of(new TagPermit("x", 2, null, null)),
        List.of(
            queuedStep(t1, 1, "A", 0, "x"),
            queuedStep(t2, 2, "A", 0, "x"),
            queuedStep(t3, 3, "A", 9, "x"),
            queuedStep(t4, 4, "A", 8, "x")));
    // t1 is released, so t3 is not swapped into the first position
    when(tagPermitDao.markStepTagPermitAcquiredAndSwapped(t3, 3, t1, 1))
        .thenReturn(new TagPermitSwap(6, 3, 1, 1, 0));
    // t3 is released by the time it is offered the second position
    when(tagPermitDao.markStepTagPermitAcquiredAndSwapped(t3, 3, t2, 2))
        .thenReturn(new TagPermitSwap(1, 3, 6, 2, 0));
    when(tagPermitDao.markStepTagPermitAcquiredAndSwapped(t4, 4, t2, 2))
        .thenReturn(new TagPermitSwap(6, 4, 6, 2, 2));
    when(tagPermitDao.markStepTagPermitAcquired(t2)).thenReturn(true);
    tagPermitTask.execute(flow, task);
    verify(tagPermitDao).markStepTagPermitAcquiredAndSwapped(t3, 3, t1, 1);
    verify(tagPermitDao).markStepTagPermitAcquiredAndSwapped(t3, 3, t2, 2);
    verify(tagPermitDao).markStepTagPermitAcquiredAndSwapped(t4, 4, t2, 2);
    verify(tagPermitDao, times(3))
        .markStepTagPermitAcquiredAndSwapped(any(), anyLong(), any(), anyLong());
    verify(tagPermitDao).markStepTagPermitAcquired(t2);
    verify(tagPermitDao, times(1)).markStepTagPermitAcquired(any());
    verify(queueSystem, times(2)).notify(any());
  }

  @Test
  public void testBlockedCandidateRemainsQueuedForNextPass() {
    UUID low = UUID.randomUUID();
    UUID high = UUID.randomUUID();
    startWith(
        List.of(new TagPermit("y", 0, null, null)),
        List.of(queuedStep(low, 1, "A", 0, "x"), queuedStep(high, 2, "A", 1, "x", "y")));
    acquireAll();
    tagPermitTask.execute(flow, task);
    verify(tagPermitDao).markStepTagPermitAcquired(low);
    verify(tagPermitDao, never()).markStepTagPermitAcquired(high);
    when(tagPermitDao.markAndLoadTagPermits(anyInt()))
        .thenReturn(List.of(new TagPermit("y", 1, null, null)));
    tagPermitTask.execute(flow, task);
    verify(tagPermitDao).markStepTagPermitAcquired(high);
  }

  @Test
  public void testReleasedQueuedStepIsNotRanked() {
    UUID holding = UUID.randomUUID();
    UUID t1 = UUID.randomUUID();
    UUID t3 = UUID.randomUUID();
    startWith(
        List.of(new TagPermit("tag1", 1, null, null)),
        List.of(
            new StepTagPermit(
                holding,
                1L,
                MaestroTagPermitTask.ACQUIRED_STATUS_CODE,
                new String[] {"tag1"},
                null,
                null,
                null,
                1L),
            queuedStep(t1, 2L, "queue1", 0, "tag1"),
            queuedStep(t3, 3L, "queue1", 3, "tag1")));
    acquireAll();

    tagPermitTask.execute(flow, task);
    verify(tagPermitDao, never()).markStepTagPermitAcquired(any());
    verify(tagPermitDao, never())
        .markStepTagPermitAcquiredAndSwapped(any(), anyLong(), any(), anyLong());

    // t3 is released while queued and the holding step releases tag1
    when(task.getCode()).thenReturn(MaestroTagPermitTask.STEP_TAG_PERMIT_DELETE_CODE);
    when(tagPermitDao.removeReleasedStepTagPermits(anyInt()))
        .thenReturn(List.of(new StepUuidSeq(t3, 3L), new StepUuidSeq(holding, 1L)))
        .thenReturn(List.of());
    tagPermitTask.execute(flow, task);

    verify(tagPermitDao, times(1)).markStepTagPermitAcquired(t1);
    verify(tagPermitDao, times(1)).markStepTagPermitAcquired(any());
    verify(tagPermitDao, never())
        .markStepTagPermitAcquiredAndSwapped(any(), anyLong(), any(), anyLong());
    verify(queueSystem, times(1)).notify(any());
  }

  @Test
  public void testQueuedStepAlreadyHoldingTagsIsRemoved() {
    UUID t1 = UUID.randomUUID();
    UUID t3 = UUID.randomUUID();
    startWith(
        List.of(new TagPermit("tag1", 3, null, null)),
        List.of(
            new StepTagPermit(
                t3,
                1L,
                MaestroTagPermitTask.ACQUIRED_STATUS_CODE,
                new String[] {"tag1"},
                null,
                null,
                null,
                1L),
            queuedStep(t3, 1L, "queue1", 3, "tag1"),
            queuedStep(t1, 2L, "queue1", 0, "tag1")));
    acquireAll();

    tagPermitTask.execute(flow, task);

    // t3 already holds tag1, so it is removed from the queue and t1 acquires in its own position
    verify(tagPermitDao, times(1)).markStepTagPermitAcquired(t1);
    verify(tagPermitDao, times(1)).markStepTagPermitAcquired(any());
    verify(tagPermitDao, never())
        .markStepTagPermitAcquiredAndSwapped(any(), anyLong(), any(), anyLong());

    tagPermitTask.execute(flow, task);

    verify(tagPermitDao, times(1)).markStepTagPermitAcquired(any());
    verify(tagPermitDao, never())
        .markStepTagPermitAcquiredAndSwapped(any(), anyLong(), any(), anyLong());
    verify(queueSystem, times(1)).notify(any());
  }
}
