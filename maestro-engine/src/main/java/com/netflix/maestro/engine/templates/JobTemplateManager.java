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
package com.netflix.maestro.engine.templates;

import com.netflix.maestro.annotations.Nullable;
import com.netflix.maestro.annotations.SuppressFBWarnings;
import com.netflix.maestro.engine.dao.MaestroJobTemplateDao;
import com.netflix.maestro.engine.execution.WorkflowSummary;
import com.netflix.maestro.engine.params.ParamsMergeHelper;
import com.netflix.maestro.engine.properties.JobTemplateCacheProperties;
import com.netflix.maestro.exceptions.MaestroNotFoundException;
import com.netflix.maestro.models.Constants;
import com.netflix.maestro.models.definition.Step;
import com.netflix.maestro.models.definition.StepType;
import com.netflix.maestro.models.definition.Tag;
import com.netflix.maestro.models.parameter.ParamDefinition;
import com.netflix.maestro.models.parameter.ParamSource;
import com.netflix.maestro.models.parameter.Parameter;
import com.netflix.maestro.models.stepruntime.JobTemplate;
import com.netflix.maestro.utils.Checks;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Job schema manager to manage job template definitions from DB. The job (i.e. step subtype)
 * schemas are loaded from database table, which are defined by the subtype owners by making an API
 * call. For example, we can define different jobs based on kubernetes with different schemas. Each
 * job can be identified as a subtype of kubernetes step type.
 */
@SuppressFBWarnings("EI_EXPOSE_REP")
public class JobTemplateManager {
  private record JobKey(String jobType, String version) {}

  private record Schema(JobTemplate.Definition definition, long expiredAt) {
    public boolean isExpired() {
      return expiredAt > 0 && System.currentTimeMillis() > expiredAt;
    }
  }

  // Job template cache has no size limit. If needed, we can add LRU cache here.
  private final Map<JobKey, Schema> schemaCache = new ConcurrentHashMap<>();

  private final MaestroJobTemplateDao jobTemplateDao;
  private final JobTemplateCacheProperties properties;

  public JobTemplateManager(
      MaestroJobTemplateDao jobTemplateDao, JobTemplateCacheProperties properties) {
    this.jobTemplateDao = jobTemplateDao;
    this.properties = properties;
  }

  /**
   * Load runtime parameters based on the step type and its subtype.
   *
   * @return a collection of runtime generated parameters to inject
   * @param workflowSummary workflow summary
   * @param step step definition
   */
  public Map<String, ParamDefinition> loadRuntimeParams(
      WorkflowSummary workflowSummary, Step step) {
    String version = getJobTemplateVersion(workflowSummary, step);
    var allTemplates = loadAllTemplates(step, version);
    Map<String, ParamDefinition> allParams =
        allTemplates.stream()
            .map(JobTemplate.Definition::getParams)
            .filter(Objects::nonNull)
            .flatMap(p -> p.entrySet().stream())
            .collect(
                Collectors.toMap(
                    Map.Entry::getKey, Map.Entry::getValue, (u, v) -> v, LinkedHashMap::new));
    // merge workflow level params into template schema introduced params.
    mergeWorkflowParamsIntoSchemaParams(allParams, workflowSummary.getParams());
    return Map.copyOf(allParams);
  }

  /**
   * Resolve the job template version for a step. The step's subtype version wins, then the
   * workflow's job_template_version param, then the default version.
   *
   * @param workflowSummary workflow summary
   * @param step step definition
   * @return the job template version to use
   */
  public String getJobTemplateVersion(WorkflowSummary workflowSummary, Step step) {
    return resolveJobTemplateVersion(workflowSummary, step.getSubTypeVersion());
  }

  private String resolveJobTemplateVersion(
      WorkflowSummary workflowSummary, @Nullable String subTypeVersion) {
    // subtype version is used for job template versioning if present.
    String version = subTypeVersion;
    if (version == null
        && workflowSummary.getParams() != null
        && workflowSummary.getParams().containsKey(Constants.JOB_TEMPLATE_VERSION_PARAM)) {
      version =
          workflowSummary
              .getParams()
              .get(Constants.JOB_TEMPLATE_VERSION_PARAM)
              .getEvaluatedResultString();
    }
    if (version == null || version.isEmpty()) {
      version = Constants.DEFAULT_JOB_TEMPLATE_VERSION;
    }
    return version;
  }

  /**
   * Load runtime parameters based on the step type and its subtype.
   *
   * @return a collection of runtime generated parameters to inject
   * @param workflowSummary workflow summary
   * @param step step definition
   */
  public List<Tag> loadTags(WorkflowSummary workflowSummary, Step step) {
    String version = getJobTemplateVersion(workflowSummary, step);
    var allTemplates = loadAllTemplates(step, version);
    var allTags =
        allTemplates.stream()
            .map(JobTemplate.Definition::getTags)
            .filter(Objects::nonNull)
            .flatMap(Collection::stream)
            .collect(Collectors.toMap(Tag::getName, t -> t, (u, v) -> v, LinkedHashMap::new));
    return List.copyOf(allTags.values());
  }

  /**
   * Find the registered job template definition of a step's subtype. The definition is the one
   * registered for the subtype only and is not merged from inherit_from templates. The returned
   * definition is cached and must not be mutated.
   *
   * @param step step definition
   * @param version job template version
   * @return the registered definition, or empty if there is no such job template
   */
  public Optional<JobTemplate.Definition> findDefinition(Step step, String version) {
    var jobTemplateDef = loadJobTemplateSchema(step.getSubType(), version);
    if (jobTemplateDef != null) {
      checkStepType(jobTemplateDef, step);
    }
    return Optional.ofNullable(jobTemplateDef);
  }

  /**
   * Load the registered job template definition of a step's subtype, which must exist.
   *
   * @param step step definition
   * @param version job template version
   * @return the registered definition
   */
  public JobTemplate.Definition loadDefinition(Step step, String version) {
    return findDefinition(step, version)
        .orElseThrow(
            () ->
                new MaestroNotFoundException(
                    "Cannot find the job template [%s][%s] for the template step [%s]",
                    step.getSubType(), version, step.getId()));
  }

  private void checkStepType(JobTemplate.Definition jobTemplateDef, Step step) {
    Checks.checkTrue(
        jobTemplateDef.getStepType() == step.getType(),
        "Job template definition step type [%s] does not match the current step type [%s]",
        jobTemplateDef.getStepType(),
        step.getType());
  }

  /**
   * Load job type's corresponding step type.
   *
   * @param jobType job type id
   * @param version job type version
   * @return the job step type
   */
  public StepType loadStepType(String jobType, @Nullable String version) {
    var jobVersion = version == null ? Constants.DEFAULT_JOB_TEMPLATE_VERSION : version;
    var template = loadJobTemplateSchema(jobType, jobVersion);
    if (template == null) {
      return null;
    } else {
      return template.getStepType();
    }
  }

  /**
   * Load the job types a sub type inherits from, following the {@code inherit_from} chain of its
   * job templates. The list is in pre-order, so a direct parent comes before that parent's own
   * ancestors. A job type with no template, or no {@code inherit_from}, has no ancestors. A job
   * type already on the path is skipped, so a cyclic chain terminates.
   *
   * @param workflowSummary workflow summary, used to resolve the job template version
   * @param subType the step sub type whose ancestors to load
   * @param subTypeVersion the step sub type version, or null to use the workflow or default version
   * @return the ancestor job types, nearest first
   */
  public List<String> loadAncestorJobTypes(
      WorkflowSummary workflowSummary, String subType, @Nullable String subTypeVersion) {
    List<String> ancestors = new ArrayList<>();
    Set<String> visited = new HashSet<>();
    visited.add(subType);
    collectAncestorJobTypes(
        subType, resolveJobTemplateVersion(workflowSummary, subTypeVersion), ancestors, visited);
    return List.copyOf(ancestors);
  }

  private void collectAncestorJobTypes(
      String jobType, String version, List<String> ancestors, Set<String> visited) {
    var jobTemplateDef = loadJobTemplateSchema(jobType, version);
    if (jobTemplateDef == null || jobTemplateDef.getInheritFrom() == null) {
      return;
    }
    for (var parent : jobTemplateDef.getInheritFrom().entrySet()) {
      if (visited.add(parent.getKey())) {
        ancestors.add(parent.getKey());
        collectAncestorJobTypes(parent.getKey(), parent.getValue(), ancestors, visited);
      }
    }
  }

  /**
   * Load all related (itself and ancestors) job template definitions based on its subtype and
   * version.
   *
   * @return a collection of related job template definitions
   * @param step step definition
   * @param version job template version
   */
  private List<JobTemplate.Definition> loadAllTemplates(Step step, String version) {
    List<JobTemplate.Definition> parentTemplates = new ArrayList<>();
    var jobTemplateDef = loadJobTemplateSchema(step.getSubType(), version);
    if (jobTemplateDef != null) {
      checkStepType(jobTemplateDef, step);

      if (jobTemplateDef.getInheritFrom() != null) {
        Set<String> visited = new HashSet<>();
        for (var parent : jobTemplateDef.getInheritFrom().entrySet()) {
          fetchParentTemplates(step, parent.getKey(), parent.getValue(), parentTemplates, visited);
        }
      }

      parentTemplates.add(jobTemplateDef);
    }
    return parentTemplates;
  }

  /**
   * Recursively fetch templates from parent job template definitions.
   *
   * @param jobType the job type to fetch its related job templates
   * @param version the version of the job template
   * @param allTemplates List to accumulate all fetched job templates
   * @param visited set to track visited job types for cycle detection
   */
  private void fetchParentTemplates(
      Step step,
      String jobType,
      String version,
      List<JobTemplate.Definition> allTemplates,
      Set<String> visited) {
    Checks.checkTrue(
        !visited.contains(jobType),
        "Cyclic dependency detected for step [%s][%s][%s] when inheriting job type [%s]",
        step.getId(),
        step.getType().name(),
        step.getSubType(),
        jobType);
    visited.add(jobType);

    var jobTemplateDef = loadJobTemplateSchema(jobType, version);
    if (jobTemplateDef != null) {
      if (jobTemplateDef.getInheritFrom() != null) {
        for (var parent : jobTemplateDef.getInheritFrom().entrySet()) {
          fetchParentTemplates(step, parent.getKey(), parent.getValue(), allTemplates, visited);
        }
      }

      allTemplates.add(jobTemplateDef);
    }

    visited.remove(jobType);
  }

  /**
   * Load job template schema from cache or DB.
   *
   * @param jobType job type id
   * @param version job type version
   * @return the job template definition
   */
  private JobTemplate.Definition loadJobTemplateSchema(String jobType, String version) {
    if (jobType != null) {
      var jobKey = new JobKey(jobType, version);
      Schema schema =
          schemaCache.computeIfAbsent(
              jobKey,
              key -> {
                var jobTemplate = jobTemplateDao.getJobTemplate(jobType, version);
                if (jobTemplate != null) {
                  return new Schema(
                      jobTemplate.getDefinition(),
                      System.currentTimeMillis() + properties.getCacheTtl());
                } else {
                  return null;
                }
              });
      if (schema != null && !schema.isExpired()) {
        return schema.definition();
      } else if (schema != null) {
        schemaCache.remove(jobKey);
        return loadJobTemplateSchema(jobType, version);
      }
    }
    return null;
  }

  /**
   * Merge workflow parameters into job template schema parameters. Only parameters that exist in
   * schema will be merged.
   *
   * @param schemaParams the job template schema parameters to merge into
   * @param workflowParams the workflow parameters to merge from
   */
  private void mergeWorkflowParamsIntoSchemaParams(
      Map<String, ParamDefinition> schemaParams, Map<String, Parameter> workflowParams) {
    if (workflowParams == null || workflowParams.isEmpty()) {
      return;
    }
    Map<String, ParamDefinition> workflowParamDefs =
        workflowParams.keySet().stream()
            .filter(schemaParams::containsKey)
            .collect(
                Collectors.toMap(
                    Function.identity(),
                    paramName -> workflowParams.get(paramName).toDefinition()));

    ParamsMergeHelper.mergeParams(
        schemaParams,
        workflowParamDefs,
        new ParamsMergeHelper.MergeContext(ParamSource.WORKFLOW_PARAMETER, false, true, false));
  }
}
