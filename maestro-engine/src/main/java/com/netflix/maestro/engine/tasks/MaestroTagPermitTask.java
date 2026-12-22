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

import com.netflix.maestro.engine.dao.MaestroTagPermitDao;
import com.netflix.maestro.engine.dto.StepTagPermit;
import com.netflix.maestro.engine.dto.StepUuidSeq;
import com.netflix.maestro.engine.dto.TagPermitSwap;
import com.netflix.maestro.engine.metrics.MetricConstants;
import com.netflix.maestro.engine.properties.TagPermitTaskProperties;
import com.netflix.maestro.flow.models.Flow;
import com.netflix.maestro.flow.models.Task;
import com.netflix.maestro.flow.runtime.FlowTask;
import com.netflix.maestro.metrics.MaestroMetrics;
import com.netflix.maestro.models.Constants;
import com.netflix.maestro.models.tagpermits.TagPermit;
import com.netflix.maestro.queue.MaestroQueueSystem;
import com.netflix.maestro.queue.models.MessageDto;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.UUID;
import lombok.extern.slf4j.Slf4j;

/**
 * Maestro Tag permit task is an internal step to scan and acquire tag permits for user steps. This
 * is an internal task and should not be used externally by users.
 */
@Slf4j
public final class MaestroTagPermitTask implements FlowTask {
  /** Status code for step acquired tag permits. */
  public static final int ACQUIRED_STATUS_CODE = 7;

  /** Default action code. */
  public static final int DEFAULT_ACTION_CODE = 0;

  /** Action code for deleting tag permit. */
  public static final int TAG_PERMIT_DELETE_CODE = 1;

  /** Action code for deleting step tag permit record. */
  public static final int STEP_TAG_PERMIT_DELETE_CODE = 2;

  /** Action code for tag permit limit change. */
  public static final int TAG_PERMIT_CHANGE_CODE = 3;

  /** Action code for new step tag permit acquiring. */
  public static final int STEP_TAG_PERMIT_CHANGE_CODE = 4;

  /** Rank order within an ordering queue: higher weight first, then earlier creation time. */
  private static final Comparator<StepTagPermit> RANK_ORDER =
      Comparator.comparingInt((StepTagPermit stp) -> stp.priority().weight())
          .reversed()
          .thenComparingLong(StepTagPermit::createTime)
          .thenComparing(StepTagPermit::uuid);

  private final MaestroTagPermitDao tagPermitDao;
  private final TagPermitTaskProperties properties;
  private final MaestroQueueSystem queueSystem;
  private final MaestroMetrics metrics;

  private static final class TagPermitTaskState {
    // key is tag, val is maxAllowed permits
    private final Map<String, Integer> tagPermits = new HashMap<>();
    // for tag permit not saved in DB and come from the tag directly.
    private final Map<String, Integer> tmpTagPermits = new HashMap<>();

    // key is tag, val is set of step uuids using this tag
    private final Map<String, Set<UUID>> tagUsage = new HashMap<>();
    // key is step uuid, val is set of tags used by this step
    private final Map<UUID, Set<String>> stepHoldingTags = new HashMap<>();

    // key is seq_num, value is step tag permit
    private final SortedMap<Long, StepTagPermit> queuedSteps = new TreeMap<>();
    // key is ordering queue, val is its queued steps in rank order, each mapped to the step
    // tag permit holding its current seq_num
    private final Map<String, SortedMap<StepTagPermit, StepTagPermit>> rankedSteps =
        new HashMap<>();

    // key is step uuid, val is a queued step found released or missing during a pass. Removing it
    // from either tree while iterating invalidates the iterator, so it is removed after the pass
    private final Map<UUID, StepTagPermit> goneSteps = new HashMap<>();

    private static final int QUEUED_STATUS_CODE = 6;
    private StepTagPermit pendingCandidate;
    private StepTagPermit pendingHolder;
    private long lastCleanupTs;
    private long maxSeqNum;

    private void addTagPermits(List<TagPermit> tps) {
      tps.forEach(tp -> tagPermits.put(tp.getTag(), tp.getMaxAllowed()));
    }

    private void removeTagPermit(String tag) {
      tagPermits.remove(tag);
    }

    private void removeStep(StepUuidSeq stepUuidSeq) {
      var tags = stepHoldingTags.remove(stepUuidSeq.uuid());
      if (tags != null) {
        for (String tag : tags) {
          tagUsage.get(tag).remove(stepUuidSeq.uuid());
          if (tagUsage.get(tag).isEmpty()) {
            tagUsage.remove(tag);
            tmpTagPermits.remove(tag);
          }
        }
      }
      StepTagPermit queued = queuedSteps.get(stepUuidSeq.seqNum());
      if (queued != null && queued.uuid().equals(stepUuidSeq.uuid())) {
        removeQueuedStep(queued);
      }
    }

    private void removeQueuedStep(StepTagPermit step) {
      StepTagPermit current = step;
      if (step.priority() != null) {
        var ranked = rankedSteps.get(step.priority().queue());
        if (ranked != null) {
          var moved = ranked.remove(step);
          if (moved != null) {
            current = moved;
          }
        }
      }
      StepTagPermit holder = queuedSteps.get(current.seqNum());
      if (holder != null && holder.uuid().equals(step.uuid())) {
        queuedSteps.remove(current.seqNum());
      }
    }

    @SuppressWarnings("PMD.AvoidInstantiatingObjectsInLoops")
    private void addStepTagPermit(StepTagPermit stp) {
      if (stp.status() == ACQUIRED_STATUS_CODE) { // acquired
        stepHoldingTags.put(stp.uuid(), new HashSet<>(List.of(stp.tags())));
        for (int i = 0; i < stp.tags().length; ++i) {
          String tag = stp.tags()[i];
          tagUsage.computeIfAbsent(tag, t -> new HashSet<>()).add(stp.uuid());

          Integer limit = stp.limits() == null ? null : stp.limits()[i];
          if (limit != null) {
            tmpTagPermits.put(tag, limit);
          }
        }
      } else { // queued
        queuedSteps.put(stp.seqNum(), stp);
        if (stp.priority() != null) {
          rankedSteps
              .computeIfAbsent(stp.priority().queue(), ns -> new TreeMap<>(RANK_ORDER))
              .put(stp, stp);
        }
      }
      if (stp.seqNum() > maxSeqNum) {
        maxSeqNum = stp.seqNum();
      }
    }

    private boolean reachedLimit(String tag, Integer limit) {
      Integer maxAllowed = tagPermits.get(tag);
      if (maxAllowed == null) {
        maxAllowed = tmpTagPermits.getOrDefault(tag, limit);
      }
      if (maxAllowed == null) {
        return false; // no limit
      }
      int used = tagUsage.getOrDefault(tag, Set.of()).size();
      return used >= maxAllowed;
    }

    private boolean canAcquire(StepTagPermit step) {
      for (int i = 0; i < step.tags().length; ++i) {
        if (reachedLimit(step.tags()[i], step.limits()[i])) {
          return false;
        }
      }
      return true;
    }

    private void recordAcquisition(StepTagPermit step, long seqNum) {
      addStepTagPermit(
          new StepTagPermit(
              step.uuid(),
              seqNum,
              ACQUIRED_STATUS_CODE,
              step.tags(),
              null,
              null,
              step.priority(),
              step.createTime()));
    }

    private void wakeUp(
        StepTagPermit step, MaestroQueueSystem queueSystem, MaestroMetrics metrics) {
      var event = step.event();
      queueSystem.notify(
          MessageDto.createMessageForWakeUp(
              event.getInfo(),
              event.getMessage(),
              event.getAuthor().getName(),
              DEFAULT_ACTION_CODE));
      metrics.counter(MetricConstants.TAG_PERMIT_ACQUIRED_METRIC, getClass());
    }

    @SuppressWarnings("PMD.NullAssignment")
    private void clearPending() {
      pendingCandidate = null;
      pendingHolder = null;
    }

    // A failed call may have committed. Restore both positions before cleanup uses their seq_nums.
    private void recoverPending(
        MaestroTagPermitDao dao, MaestroQueueSystem queueSystem, MaestroMetrics metrics) {
      if (pendingCandidate == null) {
        return;
      }
      StepTagPermit candidate = pendingCandidate;
      StepTagPermit holder = pendingHolder;
      TagPermitSwap result = dao.getTagPermitSwap(candidate.uuid(), holder.uuid());
      removeQueuedStep(candidate);
      removeQueuedStep(holder);
      if (result.holderStatus() == ACQUIRED_STATUS_CODE) {
        recordAcquisition(holder, result.holderSeqNum());
      } else if (result.holderStatus() == QUEUED_STATUS_CODE) {
        addStepTagPermit(holder.withSeqNum(result.holderSeqNum()));
      }
      if (result.candidateStatus() == QUEUED_STATUS_CODE) {
        addStepTagPermit(candidate.withSeqNum(result.candidateSeqNum()));
      } else if (result.candidateStatus() == ACQUIRED_STATUS_CODE) {
        recordAcquisition(candidate, result.candidateSeqNum());
      }
      clearPending();
      if (result.candidateStatus() == ACQUIRED_STATUS_CODE) {
        wakeUp(candidate, queueSystem, metrics);
      }
    }

    private static final class RankCursor {
      private final Iterator<StepTagPermit> steps;
      // A vanished holder costs its queue a position, but the candidate keeps its rank.
      private StepTagPermit retained;

      private RankCursor(Iterator<StepTagPermit> steps) {
        this.steps = steps;
      }

      @SuppressWarnings("PMD.NullAssignment")
      private StepTagPermit next() {
        if (retained != null) {
          StepTagPermit step = retained;
          retained = null;
          return step;
        }
        return steps.hasNext() ? steps.next() : null;
      }
    }

    private boolean isGone(StepTagPermit step) {
      return !goneSteps.isEmpty() && goneSteps.containsKey(step.uuid());
    }

    private RankCursor rankCursor(String queue) {
      return new RankCursor(rankedSteps.get(queue).values().iterator());
    }

    private void assignTagPermits(
        MaestroTagPermitDao dao, MaestroQueueSystem queueSystem, MaestroMetrics metrics) {
      Map<String, RankCursor> cursors = new HashMap<>();
      Iterator<StepTagPermit> positions = queuedSteps.values().iterator();
      try {
        while (positions.hasNext()) {
          StepTagPermit holder = positions.next();
          if (isGone(holder)) {
            continue;
          }
          RankCursor cursor =
              holder.priority() == null
                  ? null
                  : cursors.computeIfAbsent(holder.priority().queue(), this::rankCursor);
          StepTagPermit winner = acquireAtPosition(dao, holder, cursor);
          if (winner != null) {
            positions.remove();
            if (cursor != null) {
              cursor.steps.remove();
            }
            if (winner.seqNum() != holder.seqNum()) {
              // Replace existing values only. Neither iterator is invalidated.
              addStepTagPermit(holder.withSeqNum(winner.seqNum()));
            }
            recordAcquisition(winner, holder.seqNum());
            wakeUp(winner, queueSystem, metrics);
          } else if (cursor != null && pendingCandidate != null) {
            // An already acquired row needs reconciliation before we can assign more permits.
            break;
          }
        }
      } finally {
        if (!goneSteps.isEmpty()) {
          goneSteps.values().forEach(this::removeQueuedStep);
          goneSteps.clear();
        }
        rankedSteps.values().removeIf(Map::isEmpty);
      }
    }

    private StepTagPermit acquireAtPosition(
        MaestroTagPermitDao dao, StepTagPermit holder, RankCursor cursor) {
      // Usage only grows in this pass. Skip blocked candidates without spending the position.
      do {
        StepTagPermit step = cursor == null ? holder : cursor.next();
        if (step == null) {
          return null;
        }
        if (isGone(step)) {
          continue;
        }
        if (stepHoldingTags.containsKey(step.uuid())) {
          goneSteps.put(step.uuid(), step);
          if (step.seqNum() == holder.seqNum()) {
            return null;
          }
          continue;
        }
        if (!canAcquire(step)) {
          continue;
        }
        if (step.seqNum() == holder.seqNum()) {
          return dao.markStepTagPermitAcquired(step.uuid()) ? step : null;
        }
        // Only a swap is tracked. If its call fails, the next pass reads both steps back.
        pendingCandidate = step;
        pendingHolder = holder;
        TagPermitSwap result =
            dao.markStepTagPermitAcquiredAndSwapped(
                step.uuid(), step.seqNum(), holder.uuid(), holder.seqNum());
        if (result.updated() == 2) {
          clearPending();
          return step;
        }
        if (result.candidateStatus() == ACQUIRED_STATUS_CODE
            || result.holderStatus() == ACQUIRED_STATUS_CODE) {
          return null;
        }
        clearPending();
        if (result.candidateStatus() != QUEUED_STATUS_CODE) {
          goneSteps.put(step.uuid(), step);
        }
        if (result.holderStatus() != QUEUED_STATUS_CODE) {
          goneSteps.put(holder.uuid(), holder);
          if (result.candidateStatus() == QUEUED_STATUS_CODE) {
            cursor.retained = step;
          }
          return null;
        }
      } while (cursor != null);
      return null;
    }
  }

  /** Constructor. */
  public MaestroTagPermitTask(
      MaestroTagPermitDao tagPermitDao,
      TagPermitTaskProperties properties,
      MaestroQueueSystem queueSystem,
      MaestroMetrics metrics) {
    this.tagPermitDao = tagPermitDao;
    this.properties = properties;
    this.queueSystem = queueSystem;
    this.metrics = metrics;
  }

  /** start will load all tag permit info from database. */
  @Override
  public void start(Flow flow, Task task) {
    long start = System.nanoTime();
    TagPermitTaskState state = new TagPermitTaskState();

    // load all synced tag permit and step tag permit info from database to memory
    loadTagPermitsToState(state);
    loadStepTagPermitsToState(state);

    long duration = System.nanoTime() - start;
    LOG.info("took [{}] ns to load tag permits and step tag permits", duration);
    metrics.timer(MetricConstants.TAG_PERMIT_START_DURATION_METRIC, duration, getClass());

    task.getOutputData().put(Constants.STEP_RUNTIME_SUMMARY_FIELD, state);
  }

  private void loadTagPermitsToState(TagPermitTaskState state) {
    int cnt = properties.getBatchSize();
    String cursor = "";
    while (cnt == properties.getBatchSize()) {
      List<TagPermit> res = tagPermitDao.getSyncedTagPermits(cursor, properties.getBatchSize());
      if (!res.isEmpty()) {
        state.addTagPermits(res);
        cursor = res.getLast().getTag();
      }
      cnt = res.size();
    }
  }

  private void loadStepTagPermitsToState(TagPermitTaskState state) {
    int loaded = properties.getBatchSize();
    UUID cursor = null;
    while (loaded == properties.getBatchSize()) {
      List<StepTagPermit> res = tagPermitDao.loadStepTagPermits(cursor, properties.getBatchSize());
      if (!res.isEmpty()) {
        res.forEach(state::addStepTagPermit);
        cursor = res.getLast().uuid();
      }
      loaded = res.size();
    }
  }

  /**
   * Execute will load unknown records, also, reload tag permit limit if longer than 30sec, etc.
   *
   * <p>Maestro tag permit task leverages the task code to indicate the action:
   * <li>- default action code, e.g. normal scan: code = 0
   * <li>- tag permit delete notification: code = 1
   * <li>- step tag permit release notification: code = 2
   * <li>- tag permit change notification: code = 3
   * <li>- new acquiring step tag permit request: code = 4
   */
  @Override
  public boolean execute(Flow flow, Task task) {
    int code = task.getCode();
    TagPermitTaskState state =
        (TagPermitTaskState) task.getOutputData().get(Constants.STEP_RUNTIME_SUMMARY_FIELD);
    state.recoverPending(tagPermitDao, queueSystem, metrics);
    cleanUpIfNeeded(state, code);

    if (code == DEFAULT_ACTION_CODE || code == TAG_PERMIT_CHANGE_CODE) {
      markAndLoadTagPermitsToState(state);
    }
    if (code == DEFAULT_ACTION_CODE || code == STEP_TAG_PERMIT_CHANGE_CODE) {
      markAndLoadStepTagPermitsToState(state);
    }

    state.assignTagPermits(tagPermitDao, queueSystem, metrics);

    task.setStartDelayInMillis(properties.getScanInterval());
    metrics.counter(MetricConstants.TAG_PERMIT_EXECUTION_METRIC, getClass());
    return false;
  }

  private void cleanUpIfNeeded(TagPermitTaskState state, int code) {
    boolean needCleanup =
        System.currentTimeMillis() - state.lastCleanupTs >= properties.getCleanUpInterval();
    if (code == TAG_PERMIT_DELETE_CODE || needCleanup) {
      int cnt = properties.getBatchSize();
      while (cnt == properties.getBatchSize()) {
        List<String> tags = tagPermitDao.removeTagPermits(properties.getBatchSize());
        tags.forEach(state::removeTagPermit);
        cnt = tags.size();
        LOG.info("Deleted [{}] tag permits", cnt);
      }
    }
    if (code == STEP_TAG_PERMIT_DELETE_CODE || needCleanup) {
      int cnt = properties.getBatchSize();
      while (cnt == properties.getBatchSize()) {
        var res = tagPermitDao.removeReleasedStepTagPermits(properties.getBatchSize());
        res.forEach(state::removeStep);
        cnt = res.size();
        LOG.info("Deleted [{}] step tag permit status records", cnt);
      }
    }
    if (needCleanup) {
      state.lastCleanupTs = System.currentTimeMillis();
    }
  }

  private void markAndLoadTagPermitsToState(TagPermitTaskState state) {
    int cnt = properties.getBatchSize();
    while (cnt == properties.getBatchSize()) {
      var res = tagPermitDao.markAndLoadTagPermits(properties.getBatchSize());
      state.addTagPermits(res);
      cnt = res.size();
      LOG.info("Marked and loaded [{}] tag permits synced", cnt);
    }
  }

  private void markAndLoadStepTagPermitsToState(TagPermitTaskState state) {
    int cnt = properties.getBatchSize();
    while (cnt == properties.getBatchSize()) {
      var res = tagPermitDao.markAndLoadStepTagPermits(state.maxSeqNum, properties.getBatchSize());
      res.forEach(state::addStepTagPermit);
      cnt = res.size();
      LOG.info("Marked and loaded [{}] step tag permits synced", cnt);
    }
  }
}
