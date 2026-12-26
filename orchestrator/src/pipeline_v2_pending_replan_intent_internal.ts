/**
 * Shared read-only verification of the loaded prepare-time revise_task intent
 * wrapper. Used by the planning-run-plan handoff and by the read-only inspect
 * pending-replan consistency validation; there is no second artifact shape or
 * binding predicate.
 */
import type { PipelineV2ReviseTaskIntentManifest } from "./pipeline_v2_run_plan_manifests.ts";
import { isLowercaseSha256 } from "./pipeline_v2_scalar.ts";
import type { PipelineV2RunState } from "./pipeline_v2_state.ts";

export interface PipelineV2PendingReplanWaitBinding {
  readonly index: number;
  readonly intent?: { readonly intent_sha256: string };
}

export type PipelineV2PendingReplanIntentFailureReason = "invalid_result" | "invalid_state";

export type VerifiedPipelineV2PendingReplanIntent =
  | {
      readonly ok: true;
      readonly intent: Record<string, unknown>;
      readonly manifest: PipelineV2ReviseTaskIntentManifest;
      readonly digest: string;
    }
  | {
      readonly ok: false;
      readonly reason: PipelineV2PendingReplanIntentFailureReason;
      readonly message: string;
    };

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function fail(
  reason: PipelineV2PendingReplanIntentFailureReason,
  message: string,
): VerifiedPipelineV2PendingReplanIntent {
  return { ok: false, reason, message };
}

export function verifyPipelineV2PendingReplanIntentWrapper(
  wrapper: unknown,
  state: PipelineV2RunState,
  targetWait: PipelineV2PendingReplanWaitBinding,
): VerifiedPipelineV2PendingReplanIntent {
  if (!isRecord(wrapper)) {
    return fail("invalid_result", "the intent loader returned an unexpected shape");
  }
  const actualKeys = Object.keys(wrapper).sort().join(",");
  const expectedKeys = ["intent", "intent_path"].sort().join(",");
  if (actualKeys !== expectedKeys) {
    return fail("invalid_result", "the intent loader wrapper does not carry the exact contract field set");
  }
  if (typeof wrapper["intent_path"] !== "string") {
    return fail("invalid_result", "the intent loader wrapper is malformed");
  }
  const intent = wrapper["intent"];
  if (!isRecord(intent) || !isRecord(intent["manifest"]) || intent["manifest"]["kind"] !== "revise_task_intent") {
    return fail("invalid_result", "the loaded intent is not a prepared revise_task intent");
  }
  const digest = intent["sha256"];
  if (typeof digest !== "string" || !isLowercaseSha256(digest)) {
    return fail("invalid_result", "the loaded intent is not a prepared revise_task intent");
  }
  const manifest = intent["manifest"] as Record<string, unknown>;
  if (manifest["run_id"] !== state.run_id || manifest["wait_index"] !== targetWait.index) {
    return fail("invalid_state", "the loaded intent does not bind to the durable run and wait");
  }
  if (intent["sha256"] !== targetWait.intent?.intent_sha256) {
    return fail("invalid_state", "the loaded intent does not match the accepted durable intent");
  }
  const ledger = state.task_revisions;
  if (!Array.isArray(ledger)) {
    return fail("invalid_state", "the durable task ledger is malformed");
  }
  const bound = ledger.filter((entry) => entry.wait_index === targetWait.index);
  if (bound.length !== 1) {
    return fail("invalid_state", "the durable run does not carry exactly one wait-bound task revision");
  }
  const taskRecord = bound[0];
  if (taskRecord === undefined) {
    return fail("invalid_state", "the durable run does not carry exactly one wait-bound task revision");
  }
  if (
    manifest["task_id"] !== taskRecord.task_id ||
    manifest["new_task_revision_sha256"] !== taskRecord.sha256
  ) {
    return fail("invalid_state", "the loaded intent does not bind to the accepted task revision");
  }
  return {
    ok: true,
    intent,
    manifest: manifest as unknown as PipelineV2ReviseTaskIntentManifest,
    digest,
  };
}
