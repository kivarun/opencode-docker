/**
 * Internal read-only resolution of one historical stage generation to its
 * accepted compiled plan.
 *
 * A resolver instance pins one validated durable-state snapshot at
 * construction. Each resolution selects the exact durable generation and
 * its unique durable plan-ledger record, restores the plan through the
 * single existing run-plan restoration owner, and validates generation
 * membership through the single shared binding predicate. Only compiled
 * plans are cached; failures are not retained.
 */
import { requireResolvedPipelineV2Provenance, type ResolvedPipelineV2 } from "./pipeline_v2.ts";
import { compiledStageForGenerationBinding } from "./pipeline_v2_generation_binding_internal.ts";
import {
  PipelineV2StateError,
  validatePipelineV2RunState,
  type PipelineV2PlanRevisionState,
  type PipelineV2RunState,
  type PipelineV2StageGenerationRecord,
} from "./pipeline_v2_state.ts";
import {
  PipelineV2RunPlanRestoreError,
  productionRunPlanRestoreOps,
  restorePipelineV2AcceptedRunPlanInternal,
  type PipelineV2RunPlanRestoreOps,
} from "./pipeline_v2_run_plan_restore_internal.ts";
import type {
  CompiledPipelineV2RunPlan,
  CompiledPipelineV2RunPlanStage,
} from "./pipeline_v2_run_plan_compiled.ts";
import { deepFreezeValue } from "./pipeline_v2_freeze_internal.ts";
import { isPositiveSafeInteger } from "./pipeline_v2_scalar.ts";

export interface PipelineV2HistoricalGenerationPlanOptions {
  readonly pipeline: ResolvedPipelineV2;
  readonly runRoot: string;
  readonly state: unknown;
}

export interface PipelineV2GenerationPlanOptions extends PipelineV2HistoricalGenerationPlanOptions {
  readonly generationIndex: number;
}

export interface ResolvedPipelineV2GenerationPlan {
  readonly compiled_plan: CompiledPipelineV2RunPlan;
  readonly state: PipelineV2RunState;
  readonly generation: PipelineV2StageGenerationRecord;
  readonly plan_record: PipelineV2PlanRevisionState;
  readonly compiled_stage: CompiledPipelineV2RunPlanStage;
}

export interface PipelineV2HistoricalPlanResolver {
  resolveGeneration(generationIndex: number): Promise<ResolvedPipelineV2GenerationPlan>;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function invalidOptions(message: string): PipelineV2RunPlanRestoreError {
  return new PipelineV2RunPlanRestoreError("invalid_options", message, null);
}

interface CapturedLoaderMethods {
  readonly loadPlanRevision: unknown;
  readonly loadTaskRevision: unknown;
}

function captureLoaderMethods(ops: unknown): CapturedLoaderMethods {
  if (ops === undefined) {
    return {
      loadPlanRevision: productionRunPlanRestoreOps.loadPlanRevision,
      loadTaskRevision: productionRunPlanRestoreOps.loadTaskRevision,
    };
  }
  if (!isRecord(ops)) {
    throw invalidOptions("historical generation resolution requires a read-only loader record");
  }
  const loadPlanRevision = ops["loadPlanRevision"];
  const loadTaskRevision = ops["loadTaskRevision"];
  return { loadPlanRevision, loadTaskRevision };
}

function requireLoaderMethods(captured: CapturedLoaderMethods): PipelineV2RunPlanRestoreOps {
  if (
    typeof captured.loadPlanRevision !== "function" ||
    typeof captured.loadTaskRevision !== "function"
  ) {
    throw invalidOptions(
      "historical generation resolution requires read-only plan and task revision loaders",
    );
  }
  return {
    loadPlanRevision: captured.loadPlanRevision as PipelineV2RunPlanRestoreOps["loadPlanRevision"],
    loadTaskRevision: captured.loadTaskRevision as PipelineV2RunPlanRestoreOps["loadTaskRevision"],
  };
}

function requireRunRoot(runRoot: unknown): string {
  if (typeof runRoot !== "string" || runRoot === "") {
    throw invalidOptions("the run root must be a non-empty string");
  }
  return runRoot;
}

function requireRequiredValues(pipeline: unknown, state: unknown): void {
  if (pipeline === undefined || pipeline === null) {
    throw invalidOptions("historical generation resolution requires a pipeline");
  }
  if (state === undefined) {
    throw invalidOptions("historical generation resolution requires a durable run state");
  }
}

function requireGenerationIndex(value: unknown): number {
  if (!isPositiveSafeInteger(value)) {
    throw invalidOptions("the historical generation index must be a positive safe integer");
  }
  return value;
}

function validatePinnedState(state: unknown): PipelineV2RunState {
  try {
    return validatePipelineV2RunState(state);
  } catch (cause) {
    if (cause instanceof PipelineV2StateError) {
      throw new PipelineV2RunPlanRestoreError(
        "invalid_state",
        "the durable run state is missing or not a valid pipeline v2 run state document",
        null,
      );
    }
    throw cause;
  }
}

function createResolverFromPinnedState(
  pipeline: ResolvedPipelineV2,
  runRoot: string,
  pinnedState: PipelineV2RunState,
  ops: PipelineV2RunPlanRestoreOps,
): PipelineV2HistoricalPlanResolver {
  const planCache = new Map<string, Promise<CompiledPipelineV2RunPlan>>();

  const resolveGeneration = async (
    generationIndex: number,
  ): Promise<ResolvedPipelineV2GenerationPlan> => {
    const requestedGenerationIndex = requireGenerationIndex(generationIndex);
    const generation = pinnedState.generations.find(
      (entry) => entry.index === requestedGenerationIndex,
    );
    if (generation === undefined) {
      throw new PipelineV2RunPlanRestoreError(
        "invalid_state",
        "the durable run state does not carry the requested historical generation",
        pinnedState,
      );
    }
    const matchingPlanRecords = pinnedState.plan_revisions.filter(
      (record) => record.sha256 === generation.plan_sha256,
    );
    if (matchingPlanRecords.length !== 1) {
      throw new PipelineV2RunPlanRestoreError(
        "invalid_state",
        "the durable plan ledger does not carry exactly one record for the requested historical generation",
        pinnedState,
      );
    }
    const planRecord = matchingPlanRecords[0]!;
    const cacheKey = `${planRecord.revision}:${planRecord.sha256}`;
    let cachedRestoration = planCache.get(cacheKey);
    if (cachedRestoration === undefined) {
      cachedRestoration = restorePipelineV2AcceptedRunPlanInternal(
        { pipeline, runRoot, state: pinnedState },
        ops,
        { kind: "historical_generation", generationIndex: requestedGenerationIndex },
      ).then((restored) => restored.compiled_plan);
      planCache.set(cacheKey, cachedRestoration);
    }
    let compiledPlan: CompiledPipelineV2RunPlan;
    try {
      compiledPlan = await cachedRestoration;
    } catch (cause) {
      if (planCache.get(cacheKey) === cachedRestoration) {
        planCache.delete(cacheKey);
      }
      throw cause;
    }
    const compiledStage = compiledStageForGenerationBinding(compiledPlan, generation);
    if (compiledStage === null) {
      throw new PipelineV2RunPlanRestoreError(
        "pipeline_mismatch",
        "the requested historical generation does not match the accepted compiled plan stage binding",
        pinnedState,
      );
    }
    return deepFreezeValue({
      compiled_plan: compiledPlan,
      state: pinnedState,
      generation,
      plan_record: planRecord,
      compiled_stage: compiledStage,
    });
  };

  return { resolveGeneration };
}

export function createPipelineV2HistoricalPlanResolver(
  options: unknown,
  ops?: PipelineV2RunPlanRestoreOps,
): PipelineV2HistoricalPlanResolver {
  if (!isRecord(options)) {
    throw invalidOptions("historical generation resolution requires an options object");
  }
  const pipeline = options["pipeline"] as ResolvedPipelineV2;
  const runRoot = options["runRoot"];
  const state = options["state"];
  const loaderMethods = captureLoaderMethods(ops);
  const capturedOps = requireLoaderMethods(loaderMethods);
  const validatedRunRoot = requireRunRoot(runRoot);
  requireRequiredValues(pipeline, state);
  requireResolvedPipelineV2Provenance(pipeline, "pipeline v2 historical generation plan resolution");
  const pinnedState = validatePinnedState(state);
  return createResolverFromPinnedState(pipeline, validatedRunRoot, pinnedState, capturedOps);
}

export async function resolvePipelineV2GenerationPlan(
  options: unknown,
  ops?: PipelineV2RunPlanRestoreOps,
): Promise<ResolvedPipelineV2GenerationPlan> {
  if (!isRecord(options)) {
    throw invalidOptions("historical generation resolution requires an options object");
  }
  const pipeline = options["pipeline"] as ResolvedPipelineV2;
  const runRoot = options["runRoot"];
  const state = options["state"];
  const generationIndex = options["generationIndex"];
  const loaderMethods = captureLoaderMethods(ops);
  const requestedGenerationIndex = requireGenerationIndex(generationIndex);
  const capturedOps = requireLoaderMethods(loaderMethods);
  const validatedRunRoot = requireRunRoot(runRoot);
  requireRequiredValues(pipeline, state);
  requireResolvedPipelineV2Provenance(pipeline, "pipeline v2 historical generation plan resolution");
  const pinnedState = validatePinnedState(state);
  const resolver = createResolverFromPinnedState(pipeline, validatedRunRoot, pinnedState, capturedOps);
  return await resolver.resolveGeneration(requestedGenerationIndex);
}
