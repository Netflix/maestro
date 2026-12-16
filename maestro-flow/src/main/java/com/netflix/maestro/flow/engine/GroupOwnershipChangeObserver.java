package com.netflix.maestro.flow.engine;

/** Observer interface, basically. */
@SuppressWarnings("PMD.ImplicitFunctionalInterface")
public interface GroupOwnershipChangeObserver {
  /**
   * Allows notifying observers about FlowExecutor group ownership updates (claims, losses, etc).
   *
   * @param claimedGroupId The group id that was just claimed by the FlowExecutor.
   */
  void onGroupClaimed(long claimedGroupId);

  /**
   * Allows notifying observers that the FlowExecutor no longer owns a group. It is a no-op by
   * default, so observers only interested in claims do not have to implement it.
   *
   * @param lostGroupId The group id that the FlowExecutor just lost the ownership of.
   */
  default void onGroupLost(long lostGroupId) {
    // no-op by default
  }
}
