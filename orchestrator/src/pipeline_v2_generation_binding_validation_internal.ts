/**
 * Shared read-only validator of the open stage generation's binding to the
 * accepted plan revision. It is consumed by the production resume preflight
 * and by the public inspect projection; the single binding predicate remains
 * `compiledStageForGenerationBinding`.
 *
 * Only the current open stage generation is checked. Runs without an open
 * generation never touch the run-plan store. The pending-replan window
 * (a newly accepted plan revision whose previous generation is still open)
 * keeps the old generation bound to the immediately preceding accepted plan;
 * it is not compared with the latest plan and is closed by the existing
 * replanned-generation controller.
 */
import type { ResolvedPipelineV2 } from "./pipeline_v2.ts";
import { compiledStageForGenerationBinding } from "./pipeline_v2_generation_binding_internal.ts";
import { PipelineV2RunPlanManifestError } from "./pipeline_v2_run_plan_manifests.ts";
import {
  PipelineV2RunPlanRestoreError,
  restorePipelineV2AcceptedRunPlan,
} from "./pipeline_v2_run_plan_restore.ts";
import { PipelineV2RunPlanStoreError } from "./pipeline_v2_run_plan_store.ts";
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

function isPendingReplannedPreviousPlanGeneration(
  state: PipelineV2RunState,
  open: OpenGeneration,
): boolean {
  if (state.generations[state.generations.length - 1] !== open) {
    return false;
  }
  const ledger = state.plan_revisions;
  if (ledger.length < 2) {
    return false;
  }
  const latest = ledger[ledger.length - 1];
  const previous = ledger[ledger.length - 2];
  if (latest === undefined || previous === undefined) {
    return false;
  }
  return (
    latest.revision === ledger.length &&
    latest.revision > 1 &&
    previous.revision === latest.revision - 1 &&
    latest.previous_sha256 === previous.sha256 &&
    open.plan_sha256 === previous.sha256 &&
    open.plan_sha256 !== latest.sha256
  );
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

  let restored: Awaited<ReturnType<typeof restorePipelineV2AcceptedRunPlan>>;
  try {
    restored = await restorePipelineV2AcceptedRunPlan({ pipeline, runRoot, state });
  } catch (cause) {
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

  if (compiledStageForGenerationBinding(restored.compiled_plan, open) !== null) {
    return null;
  }
  if (isPendingReplannedPreviousPlanGeneration(state, open)) {
    return null;
  }
  return "pipeline_mismatch";
}
