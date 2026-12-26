/**
 * Single owner of the durable stage-generation → compiled accepted-plan
 * binding predicate used by the execution boundary and by the late
 * stage-task / stage-wait defense-in-depth checks.
 *
 * It verifies all binding dimensions together: the generation's bound plan
 * digest, the exact declaration-order position in the compiled plan, the
 * stage id and the template id. A mismatch returns null; callers keep their
 * existing typed failure owner (resume refusal pipeline_mismatch,
 * stage_task_invalid or the stage-wait invariant diagnostic).
 */
import type {
  CompiledPipelineV2RunPlan,
  CompiledPipelineV2RunPlanStage,
} from "./pipeline_v2_run_plan_compiled.ts";

export interface PipelineV2StageGenerationBinding {
  readonly plan_sha256: string;
  readonly stage_id: string;
  readonly stage_position: number;
  readonly template_id: string;
}

export function compiledStageForGenerationBinding(
  compiledPlan: CompiledPipelineV2RunPlan,
  generation: PipelineV2StageGenerationBinding,
): CompiledPipelineV2RunPlanStage | null {
  if (generation.plan_sha256 !== compiledPlan.plan_sha256) {
    return null;
  }
  if (!Number.isSafeInteger(generation.stage_position) || generation.stage_position < 1) {
    return null;
  }
  const stageIndex = compiledPlan.stages.findIndex((stage) => stage.id === generation.stage_id);
  if (stageIndex < 0 || stageIndex + 1 !== generation.stage_position) {
    return null;
  }
  const stage = compiledPlan.stages[stageIndex];
  if (stage === undefined || stage.template !== generation.template_id) {
    return null;
  }
  return stage;
}
