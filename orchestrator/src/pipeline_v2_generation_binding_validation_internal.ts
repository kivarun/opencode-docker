/**
 * Shared read-only validator of the open stage generation's binding to its
 * authoritative accepted plan revision. It is consumed by the production
 * resume preflight and by the public inspect projection; the single binding
 * predicate remains `compiledStageForGenerationBinding`.
 *
 * Only the current open stage generation is checked. Runs without an open
 * generation never touch the run-plan store. The pending-replan window
 * (a newly accepted plan revision whose previous generation is still open)
 * keeps the old generation bound to the immediately preceding accepted plan
 * revision; that previous plan is restored through the same internal
 * accepted-plan restoration machinery and the generation is validated
 * against it — never against the latest plan.
 */
import type { ResolvedPipelineV2 } from "./pipeline_v2.ts";
import { compiledStageForGenerationBinding } from "./pipeline_v2_generation_binding_internal.ts";
import type { CompiledPipelineV2RunPlan } from "./pipeline_v2_run_plan_compiled.ts";
import { PipelineV2RunPlanManifestError } from "./pipeline_v2_run_plan_manifests.ts";
import {
  PipelineV2RunPlanRestoreError,
  restorePipelineV2AcceptedRunPlan,
} from "./pipeline_v2_run_plan_restore.ts";
import {
  productionRunPlanRestoreOps,
  restorePipelineV2AcceptedRunPlanInternal,
} from "./pipeline_v2_run_plan_restore_internal.ts";
import {
  PipelineV2RunPlanStoreError,
  loadPipelineV2WaitIntent,
} from "./pipeline_v2_run_plan_store.ts";
import {
  PipelineV2ReplannedGenerationControllerError,
  validatePipelineV2ReplannedBoundaryReadOnly,
} from "./pipeline_v2_replanned_generation_controller_internal.ts";
import { verifyPipelineV2PendingReplanIntentWrapper } from "./pipeline_v2_pending_replan_intent_internal.ts";
import { PipelineV2PublicReasonError } from "./pipeline_v2_public_reason.ts";
import type { PipelineV2RunState } from "./pipeline_v2_state.ts";

export type PipelineV2GenerationBindingFailureReason =
  | "artifact_missing"
  | "artifact_modified"
  | "pipeline_mismatch"
  | "invalid_state"
  | "internal_error";

export interface ValidateOpenStageGenerationBindingOptions {
  readonly pipeline: ResolvedPipelineV2;
  readonly state: PipelineV2RunState;
  readonly runRoot: string;
}

type OpenGeneration = PipelineV2RunState["generations"][number];

type RestoredBindingPlan =
  | { readonly ok: true; readonly compiled_plan: CompiledPipelineV2RunPlan }
  | { readonly ok: false; readonly reason: PipelineV2GenerationBindingFailureReason };

function mapRestoreFailure(cause: unknown): PipelineV2GenerationBindingFailureReason {
  if (cause instanceof PipelineV2RunPlanRestoreError) {
    switch (cause.reason) {
      case "artifact_missing":
        return "artifact_missing";
      case "artifact_mismatch":
        return "artifact_modified";
      case "pipeline_mismatch":
        return "pipeline_mismatch";
      case "invalid_state":
        return "invalid_state";
      case "invalid_options":
        return "internal_error";
    }
  }
  if (cause instanceof PipelineV2RunPlanStoreError) {
    return cause.reason === "io_failure" ? "internal_error" : "artifact_modified";
  }
  if (cause instanceof PipelineV2RunPlanManifestError) {
    return "artifact_modified";
  }
  return "internal_error";
}

async function restorePlanForBinding(
  pipeline: ResolvedPipelineV2,
  state: PipelineV2RunState,
  runRoot: string,
  selection: "last" | "previous",
): Promise<RestoredBindingPlan> {
  try {
    const restored = selection === "last"
      ? await restorePipelineV2AcceptedRunPlan({ pipeline, runRoot, state })
      : await restorePipelineV2AcceptedRunPlanInternal(
          { pipeline, runRoot, state },
          productionRunPlanRestoreOps,
          "previous",
        );
    return { ok: true, compiled_plan: restored.compiled_plan };
  } catch (cause) {
    return { ok: false, reason: mapRestoreFailure(cause) };
  }
}

/**
 * The exact pending-replan lifecycle of `validateReplannedBoundary`: a new
 * plan revision is accepted while the previous plan's generation remains
 * the last open generation, its last iteration is closed through the exact
 * `replanned` wait, and the settled-but-unbound planning execution on the
 * declared revise target is still on the cursor at the wait boundary. Any
 * transition, new execution, later wait, terminal/publication/failure, or
 * missing revise proof is not this boundary and must not receive the
 * previous-plan exception.
 */
function isLegitimatePendingReplannedBoundary(
  state: PipelineV2RunState,
  open: OpenGeneration,
): boolean {
  if (state.status !== "active" || state.phase !== "running") {
    return false;
  }
  if (state.terminal !== undefined || state.run_outputs !== undefined || state.failure !== undefined) {
    return false;
  }
  if (state.generations[state.generations.length - 1] !== open) {
    return false;
  }
  if (open.closed !== undefined || open.open_iteration !== undefined) {
    return false;
  }
  const ledger = state.plan_revisions;
  if (!Array.isArray(ledger) || ledger.length < 2) {
    return false;
  }
  const latest = ledger[ledger.length - 1];
  const previous = ledger[ledger.length - 2];
  if (latest === undefined || previous === undefined) {
    return false;
  }
  if (
    latest.revision !== ledger.length ||
    latest.revision <= 1 ||
    previous.revision !== latest.revision - 1 ||
    latest.previous_sha256 !== previous.sha256 ||
    open.plan_sha256 !== previous.sha256 ||
    open.plan_sha256 === latest.sha256
  ) {
    return false;
  }
  const waits = state.waits;
  const lastWait = waits[waits.length - 1];
  if (lastWait === undefined || lastWait.response?.action_id !== "revise_task") {
    return false;
  }
  if (lastWait.intent === undefined) {
    return false;
  }
  if (lastWait.transition_count !== state.cursor.transition_count) {
    return false;
  }
  if (state.cursor.transition_count !== state.transitions.length) {
    return false;
  }
  if (state.executions.length !== state.transitions.length + 1) {
    return false;
  }
  const lastExecution = state.executions[state.executions.length - 1];
  if (lastExecution === undefined) {
    return false;
  }
  if (lastExecution.index !== state.executions.length) {
    return false;
  }
  if (lastExecution.index - 1 !== state.transitions.length) {
    return false;
  }
  if (lastExecution.index !== latest.origin_execution) {
    return false;
  }
  if (lastExecution.state_id !== state.cursor.current_state) {
    return false;
  }
  if (
    lastExecution.type !== "agent" ||
    lastExecution.execution_role !== "planning" ||
    lastExecution.phase !== "cleanup_completed" ||
    lastExecution.iteration_index !== undefined
  ) {
    return false;
  }
  const reviseActions = lastWait.actions.filter((action) => action.id === "revise_task");
  if (reviseActions.length !== 1 || reviseActions[0]?.to !== lastExecution.state_id) {
    return false;
  }
  const iterations = open.iterations;
  const lastIteration = iterations[iterations.length - 1];
  const closed = lastIteration?.closed;
  if (
    closed === undefined ||
    closed.by !== "replanned" ||
    closed.wait_index !== lastWait.index ||
    closed.closed_transition_count !== lastWait.transition_count
  ) {
    return false;
  }
  const waitBoundTasks = state.task_revisions.filter((entry) => entry.wait_index === lastWait.index);
  if (waitBoundTasks.length !== 1) {
    return false;
  }
  const task = waitBoundTasks[0];
  if (task === undefined || task.revision <= 1) {
    return false;
  }
  return task.intent_sha256 === lastWait.intent.intent_sha256;
}

export async function validateOpenStageGenerationBinding(
  options: ValidateOpenStageGenerationBindingOptions,
): Promise<PipelineV2GenerationBindingFailureReason | null> {
  const pipeline = options.pipeline;
  const state = options.state;
  const runRoot = options.runRoot;
  const open = state.generations.find((generation) => generation.closed === undefined);
  if (open === undefined) {
    return null;
  }

  const latest = await restorePlanForBinding(pipeline, state, runRoot, "last");
  if (!latest.ok) {
    return latest.reason;
  }
  if (compiledStageForGenerationBinding(latest.compiled_plan, open) !== null) {
    return null;
  }
  if (!isLegitimatePendingReplannedBoundary(state, open)) {
    return "pipeline_mismatch";
  }

  const previous = await restorePlanForBinding(pipeline, state, runRoot, "previous");
  if (!previous.ok) {
    return previous.reason;
  }
  return compiledStageForGenerationBinding(previous.compiled_plan, open) === null
    ? "pipeline_mismatch"
    : null;
}


/**
 * The planning-continuation preflight: the existing open generation must bind
 * its authoritative accepted plan before any planning-continuation mutation
 * (including plan acceptance). A binding failure keeps its typed restore
 * ownership; an unexpected failure uses the existing public-reason carrier.
 */
export async function requireValidOpenStageGenerationBinding(
  options: ValidateOpenStageGenerationBindingOptions,
): Promise<void> {
  const failure = await validateOpenStageGenerationBinding(options);
  if (failure === null) {
    return;
  }
  if (failure === "internal_error") {
    throw new PipelineV2PublicReasonError(
      "internal_error",
      "the open stage generation binding validation failed unexpectedly",
    );
  }
  throw new PipelineV2RunPlanRestoreError(
    failure === "artifact_modified" ? "artifact_mismatch" : failure,
    "the existing open stage generation does not bind its authoritative accepted plan",
    null,
  );
}

export type PipelineV2PendingReplanConsistencyFailureReason =
  | "artifact_missing"
  | "artifact_modified"
  | "run_state_invalid"
  | "pipeline_mismatch"
  | "internal_error";

/**
 * The read-only inspect consistency check of an accepted pending-replan
 * planning acceptance boundary. It reuses the existing wait-intent loader and
 * shared wrapper verification and the single authoritative read-only
 * `validateReplannedBoundary` (including `compiledPlanCarriesRevisedTask`),
 * mapping a handoff `plan_conflict` to the public inspect `run_state_invalid`.
 */
export async function validatePendingReplanConsistencyReadOnly(
  options: ValidateOpenStageGenerationBindingOptions,
): Promise<PipelineV2PendingReplanConsistencyFailureReason | null> {
  const pipeline = options.pipeline;
  const state = options.state;
  const runRoot = options.runRoot;
  const open = state.generations.find((generation) => generation.closed === undefined);
  if (open === undefined) {
    return null;
  }
  const ledger = state.plan_revisions;
  if (!Array.isArray(ledger) || ledger.length < 2) {
    return null;
  }
  const latestPlanRecord = ledger[ledger.length - 1];
  const currentPlanningExecution = state.executions[state.executions.length - 1];
  if (
    latestPlanRecord === undefined ||
    currentPlanningExecution === undefined ||
    latestPlanRecord.origin_execution !== currentPlanningExecution.index
  ) {
    return null;
  }
  const lastWait = state.waits[state.waits.length - 1];
  if (lastWait === undefined || lastWait.response?.action_id !== "revise_task") {
    return null;
  }
  if (lastWait.intent === undefined) {
    return "run_state_invalid";
  }

  let wrapper: unknown;
  try {
    wrapper = await loadPipelineV2WaitIntent(runRoot, lastWait.index);
  } catch (cause) {
    if (cause instanceof PipelineV2RunPlanStoreError) {
      return cause.reason === "io_failure" ? "internal_error" : "artifact_modified";
    }
    if (cause instanceof PipelineV2RunPlanManifestError) {
      return "artifact_modified";
    }
    return "internal_error";
  }
  if (wrapper === null) {
    return "artifact_missing";
  }
  const verifiedIntent = verifyPipelineV2PendingReplanIntentWrapper(wrapper, state, lastWait);
  if (!verifiedIntent.ok) {
    return "run_state_invalid";
  }

  const latest = await restorePlanForBinding(pipeline, state, runRoot, "last");
  if (!latest.ok) {
    switch (latest.reason) {
      case "artifact_missing":
      case "artifact_modified":
      case "pipeline_mismatch":
      case "internal_error":
        return latest.reason;
      case "invalid_state":
        return "run_state_invalid";
    }
  }

  try {
    validatePipelineV2ReplannedBoundaryReadOnly(
      state,
      verifiedIntent.manifest,
      verifiedIntent.digest,
      latest.compiled_plan,
    );
  } catch (cause) {
    if (cause instanceof PipelineV2ReplannedGenerationControllerError) {
      switch (cause.reason) {
        case "invalid_intent":
        case "invalid_state":
        case "revision_conflict":
        case "plan_conflict":
        case "lifecycle_conflict":
          return "run_state_invalid";
        case "state_persist_failed":
          return "internal_error";
      }
    }
    return "internal_error";
  }
  return null;
}
