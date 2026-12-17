package com.netflix.maestro.flow.engine;

/**
 * Observer interface for FlowExecutor group ownership updates (claims, losses, etc). All callbacks
 * are no-ops by default, so observers only override the ones they are interested in.
 */
public interface GroupOwnershipChangeObserver {
  /**
   * Allows notifying observers that the FlowExecutor claimed a group.
   *
   * @param claimedGroupId The group id that was just claimed by the FlowExecutor.
   */
  default void onGroupClaimed(long claimedGroupId) {
    // no-op by default
  }

  /**
   * Allows notifying observers that the FlowExecutor no longer owns a group.
   *
   * @param lostGroupId The group id that the FlowExecutor just lost the ownership of.
   */
  default void onGroupLost(long lostGroupId) {
    // no-op by default
  }
}
