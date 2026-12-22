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
package com.netflix.maestro.engine.tasks;

import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.netflix.maestro.AssertHelper;
import com.netflix.maestro.engine.dao.MaestroDaoBaseTest;
import com.netflix.maestro.engine.dao.MaestroTagPermitDao;
import com.netflix.maestro.engine.dto.StepTagPermit;
import com.netflix.maestro.engine.properties.TagPermitTaskProperties;
import com.netflix.maestro.exceptions.MaestroRetryableError;
import com.netflix.maestro.flow.models.Task;
import com.netflix.maestro.models.definition.QueueWeight;
import com.netflix.maestro.models.definition.Tag;
import com.netflix.maestro.models.definition.User;
import com.netflix.maestro.models.timeline.TimelineActionEvent;
import com.netflix.maestro.queue.MaestroQueueSystem;
import java.util.HashMap;
import java.util.List;
import java.util.UUID;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

public class MaestroTagPermitTaskDbTest extends MaestroDaoBaseTest {
  private final UUID first = UUID.randomUUID();
  private final UUID other = UUID.randomUUID();
  private final UUID high = UUID.randomUUID();
  private final User user = User.create("tester");
  private final MaestroQueueSystem queue = mock(MaestroQueueSystem.class);
  private final Task task = new Task();
  private MaestroTagPermitDao dao;
  private MaestroTagPermitTask scheduler;

  @Before
  public void setUp() {
    dao = spy(new MaestroTagPermitDao(DATA_SOURCE, MAPPER, CONFIG, metricRepo));
    TagPermitTaskProperties properties = new TagPermitTaskProperties();
    properties.setBatchSize(2);
    properties.setCleanUpInterval(Long.MAX_VALUE);
    task.setOutputData(new HashMap<>());
    scheduler = new MaestroTagPermitTask(dao, properties, queue, metricRepo);
  }

  @After
  public void tearDown() {
    for (UUID id : List.of(first, other, high)) {
      dao.releaseStepTagPermit(id);
    }
    dao.removeReleasedStepTagPermits(10);
    dao.markRemoveTagPermit("x");
    dao.markRemoveTagPermit("y");
    dao.removeTagPermits(10);
  }

  private void enqueue(UUID id, QueueWeight priority, String tag) {
    var event =
        TimelineActionEvent.builder().author(user).info(1L).message("flow").action("test").build();
    dao.insertStepTagPermit(List.of(Tag.create(tag)), id, event, priority);
  }

  private void startBlocked(QueueWeight competitor, String highTag) {
    dao.upsertTagPermit("x", 0, user, null);
    dao.upsertTagPermit("y", 0, user, null);
    enqueue(first, new QueueWeight("A", 0), "x");
    enqueue(other, competitor, "x");
    enqueue(high, new QueueWeight("A", 10), highTag);
    scheduler.start(null, task);
    scheduler.execute(null, task);
    dao.upsertTagPermit("x", 1, user, null);
    task.setCode(MaestroTagPermitTask.TAG_PERMIT_CHANGE_CODE);
  }

  private void assertWinner(UUID expected) {
    var winners =
        dao.loadStepTagPermits(null, 10).stream()
            .filter(p -> p.status() == 7)
            .map(StepTagPermit::uuid)
            .toList();
    assertEquals(List.of(expected), winners);
  }

  @Test
  public void testReleasedHolderYieldsToOtherQueue() {
    startBlocked(new QueueWeight("B", 0), "x");
    dao.releaseStepTagPermit(first);
    scheduler.execute(null, task);
    assertWinner(other);
    dao.releaseStepTagPermit(other);
    task.setCode(MaestroTagPermitTask.STEP_TAG_PERMIT_DELETE_CODE);
    scheduler.execute(null, task);
    assertWinner(high);
  }

  @Test
  public void testReleasedCandidateKeepsFirstPositionForItsQueue() {
    startBlocked(new QueueWeight("B", 0), "x");
    dao.releaseStepTagPermit(high);
    scheduler.execute(null, task);
    assertWinner(first);
  }

  @Test
  public void testBlockedCandidateDoesNotCostAPlaceAgainstUnrankedStep() {
    startBlocked(null, "y");
    scheduler.execute(null, task);
    assertWinner(first);
    scheduler.start(null, task);
    dao.releaseStepTagPermit(first);
    task.setCode(MaestroTagPermitTask.STEP_TAG_PERMIT_DELETE_CODE);
    scheduler.execute(null, task);
    assertWinner(other);
  }

  @Test
  public void testReleasedBlockedCandidateDoesNotCostAPlace() {
    startBlocked(new QueueWeight("B", 0), "y");
    dao.releaseStepTagPermit(high);
    scheduler.execute(null, task);
    assertWinner(first);
  }

  private void loseSwapResult() {
    doAnswer(
            call -> {
              call.callRealMethod();
              throw new MaestroRetryableError("lost swap result");
            })
        .doCallRealMethod()
        .when(dao)
        .markStepTagPermitAcquiredAndSwapped(any(), anyLong(), any(), anyLong());
    AssertHelper.assertThrows(
        "swap exception must propagate",
        MaestroRetryableError.class,
        "lost swap result",
        () -> scheduler.execute(null, task));
    assertWinner(high);
  }

  @Test
  public void testRecoveryBeforeCleanupAfterCommittedSwap() {
    startBlocked(null, "x");
    loseSwapResult();
    dao.releaseStepTagPermit(high);
    task.setCode(MaestroTagPermitTask.STEP_TAG_PERMIT_DELETE_CODE);
    scheduler.execute(null, task);
    assertWinner(other);
    dao.releaseStepTagPermit(other);
    scheduler.execute(null, task);
    assertWinner(first);
    verify(queue, times(2)).notify(any());
  }

  @Test
  public void testRecoveryCountsCommittedGrantEvenIfFirstReadFails() {
    startBlocked(null, "x");
    loseSwapResult();
    doThrow(new MaestroRetryableError("read failed"))
        .doCallRealMethod()
        .when(dao)
        .getTagPermitSwap(high, first);
    AssertHelper.assertThrows(
        "read failure must propagate",
        MaestroRetryableError.class,
        "read failed",
        () -> scheduler.execute(null, task));
    scheduler.execute(null, task);
    assertWinner(high);
    verify(queue).notify(any());
    verify(dao, times(2)).getTagPermitSwap(high, first);
  }

  @Test
  public void testRetryAfterReleasedHolderAndUncommittedSwap() {
    startBlocked(new QueueWeight("A", 1), "x");
    dao.releaseStepTagPermit(first);
    doThrow(new MaestroRetryableError("before swap"))
        .doCallRealMethod()
        .when(dao)
        .markStepTagPermitAcquiredAndSwapped(high, 3L, other, 2L);
    AssertHelper.assertThrows(
        "failed after deferring a removal",
        MaestroRetryableError.class,
        "before swap",
        () -> scheduler.execute(null, task));
    scheduler.execute(null, task);
    assertWinner(high);
    verify(dao, times(1)).markStepTagPermitAcquiredAndSwapped(high, 3L, first, 1L);
    assertEquals(2, dao.getTagPermitSwap(high, other).candidateSeqNum());
  }
}
