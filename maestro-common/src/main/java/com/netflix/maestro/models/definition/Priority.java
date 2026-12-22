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

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;

/**
 * Priority in the workflow properties. The engine only reads the permit ordering from it and does
 * not interpret anything else in it.
 *
 * <p>JSON without a type is a {@link DefaultPriority}. A deployment can add its own class with its
 * own JSON type name by registering it on the mapper with registerSubtypes.
 */
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NAME,
    property = "type",
    include = JsonTypeInfo.As.EXISTING_PROPERTY,
    defaultImpl = DefaultPriority.class)
@JsonSubTypes({
  @JsonSubTypes.Type(name = Priority.DEFAULT_TYPE, value = DefaultPriority.class),
})
public interface Priority {
  /** JSON type name of the default priority. */
  String DEFAULT_TYPE = "DEFAULT";

  /**
   * Get the priority type, which is also its JSON type name.
   *
   * @return the type name
   */
  @JsonProperty(access = JsonProperty.Access.READ_ONLY)
  String getType();

  /**
   * Get the ordering of the steps waiting for tag permits.
   *
   * @return the permit ordering, null means the steps keep their arrival order
   */
  PermitOrdering getPermitOrdering();
}
