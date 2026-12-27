import { basename, isAbsolute } from "node:path";
import { lstat, realpath } from "node:fs/promises";
import type { Stats } from "node:fs";
import { isErrnoException } from "./fs_checks.ts";
import { PipelineError } from "./pipeline.ts";
import { compiledTransitionFor, PipelineExecutionError } from "./pipeline_engine.ts";
import { requireResolvedPipelineV2Provenance, type ResolvedPipelineV2 } from "./pipeline_v2.ts";
import {
  PipelineV2StateError,
  pipelineV2StageIterationMembershipAt,
  validatePipelineV2RunState,
  type PipelineV2RunState,
} from "./pipeline_v2_state.ts";
import {
  PipelineV2OrchestrationError,
  compiledExecutionRoleFor,
  compiledStageTemplateFor,
} from "./pipeline_v2_orchestration.ts";
import { pipelineV2RunPipelineIdentity } from "./pipeline_v2_digest.ts";
import { compiledTerminalResultMismatch } from "./pipeline_v2_terminal_identity_internal.ts";
import { classifyPipelineV2ResumeRecovery } from "./pipeline_v2_recovery.ts";
import {
  comparePipelineV2RunIdentity,
  type PipelineV2RunIdentityField,
} from "./pipeline_v2_identity_compare.ts";
import { PipelineV2RuntimeError } from "./pipeline_v2_runtime_error.ts";
import { verifyPipelineV2WorkerLogBindings } from "./pipeline_v2_worker_log_store.ts";
import {
  loadPipelineV2ProjectProvenance,
  verifyPipelineV2InitialProjectWorkspace,
  PipelineV2ProjectProvenanceStoreError,
} from "./pipeline_v2_project_provenance_store.ts";
import {
  requireProvenanceBindingMatch,
  PipelineV2ProjectProvenanceError,
  type PreparedPipelineV2ProjectProvenance,
} from "./pipeline_v2_project_provenance.ts";
import {
  mintRestoredRunInputsSnapshot,
  verifyRestoredAcceptedHistory,
  type AcceptedStateOutput,
  type RunInputSnapshotExpectation,
  type RunInputsSnapshot,
} from "./pipeline_v2_runtime.ts";

/**
 * Read-only restoration of the pipeline v2 runtime context.
 *
 * This module rebuilds, from the trusted resolved pipeline, the durable
 * state schema v7 and the fixed orchestrator-owned `<runRoot>`, exactly
 * the runtime objects resuming an existing run needs to continue
 * execution: a
 * provenance-backed `RunInputsSnapshot`, the full accepted
 * `AcceptedStateOutput[]` history, the durable cursor and the next global
 * execution index. The original user input bindings and the project
 * source are never read again — after the run started they no longer exist
 * as a source of truth; the fixed orchestrator-owned copies are.
 *
 * The whole API is strictly read-only: nothing is created, written,
 * chmodded, linked, renamed or removed, no activation leaf is reserved or
 * created, no Session is created, no sink is called, wait manifests are
 * not touched. The coordinator's `resumePipelineV2Run` consumes exactly
 * this context; the production runner and the CLI stay unwired.
 *
 * Two public entrypoints share ONE core, differing only in the boundary
 * policy they pass and in the final projection they build — there is no
 * second restore mechanism:
 *
 *   - `restorePipelineV2RuntimeContext` — the resumable boundaries (clean
 *     active running boundaries with every execution bound, and waiting
 *     boundaries); the projection carries `next_execution_index`.
 *   - `restorePipelineV2PlanningAcceptanceContext` — the settled-but-
 *     unbound planning acceptance boundary (exactly one unbound settled
 *     agent planning execution on the durable cursor); the projection
 *     carries `planning_execution_index` instead. It classifies no plan
 *     acceptance window (fresh, partial and completed task/plan ledgers
 *     are all accepted the same way) and reads no plan artifacts or
 *     stores.
 *
 * Trust boundary and order (fail-closed):
 *
 *   1. `requireResolvedPipelineV2Provenance` — before any other action:
 *      the `state` is not read, the `runRoot` is not touched and no
 *      filesystem call happens before this gate, and a Proxy pipeline
 *      causes no getter or trap invocation;
 *   2. `validatePipelineV2RunState` — the single state validator; the
 *      result is the normalized deep-frozen snapshot the context carries;
 *   3. the entrypoint's boundary check (a narrower policy on top of
 *      the validated state, never a second state validator);
 *   4. the pipeline identity comparison against
 *      `pipelineV2RunPipelineIdentity` (exact: nested schema version,
 *      canonical bundle root, execution snapshot digest, entry state,
 *      transition budget) plus the run-id binding
 *      `basename(runRoot) === state.run_id`;
 *   5. the compiled-history verification: every durable transition must
 *      equal the exact step `compiledTransitionFor` (the single resolver
 *      the engine itself uses) produces for the walked cursor state and
 *      the recorded outcome, ending at the durable cursor — a structurally
 *      coherent but compiled-incompatible journal is rejected
 *      `pipeline_mismatch` before any filesystem access;
 *   6. the run-root layout: `<runRoot>` absolute, canonical, real
 *      non-symlink directory; `project`, `data` and `data/inputs` real
 *      non-symlink directories canonically resolving to their declared
 *      paths inside the canonical run root, with `data` and
 *      `data/inputs` keeping the orchestrator-owned mode 0700 (`project`
 *      is worker-writable, so its content and mode are never fixed and
 *      never repaired);
 *   7. the run-input snapshot restoration: the durable inputs must match
 *      the declared pipeline inputs exactly (count, declaration order,
 *      id, type, protected flag, digest), every fixed object
 *      `<runRoot>/data/inputs/<id>` is verified with the data-plane
 *      contract (kind, canonical identity, containment, clean trees, the
 *      exact `pipeline-v2-input` digest) plus a full JSON re-parse and
 *      revalidation against the declaring input's compiled schema — a
 *      matching digest alone never mints provenance — and only then is
 *      the exact snapshot built and registered in the same module-private
 *      provenance registry `snapshotRunInputs` uses (no second registry;
 *      hand-built, cloned, spread, `structuredClone`d or proxied
 *      look-alikes keep failing the existing runtime gates);
 *   8. the accepted-history reconstruction from `state.executions` only:
 *      for every agent execution with durable outputs the record set must
 *      exactly equal the declared output ports of that state in
 *      declaration order (decision executions add nothing); every record
 *      — including old, non-winning ones — is validated through the
 *      single existing accepted-history chain (fixed paths, kinds,
 *      canonical containment, the exact `pipeline-v2-output` digest
 *      framing, and full JSON re-parse plus revalidation against the
 *      declaring output port's compiled schema);
 *   9. only after the full success the deep-frozen context is returned.
 *
 * Resumable boundaries of this increment (clean boundaries without
 * unfinished work only):
 *
 *   - active: `status: "active"`, `phase: "running"`, no terminal, run
 *     outputs or failure, `executions.length === transitions.length`,
 *     every execution settled (agent `cleanup_completed`, decision
 *     `evaluated`) and therefore bound to its committed transition, and
 *     the last wait (if any) already carries its response. This includes
 *     the initial state right after `create_run` with an empty history;
 *   - waiting: `status: "waiting"`, `phase: "waiting"`, the last wait
 *     record open, all executions settled and bound, no terminal, run
 *     outputs or failure. The context of a waiting run is restorable, but
 *     the restore itself continues nothing.
 *
 * The planning-acceptance entrypoint accepts exactly one additional
 * boundary: the settled-but-unbound planning execution — active running,
 * clean, all executions settled, `executions.length ===
 * transitions.length + 1`, the unbound execution an agent planning
 * execution (`cleanup_completed`, no iteration index) sitting exactly on
 * the durable cursor, and the last wait (if any) already answered. The
 * task and plan ledgers are not interpreted: fresh, partial and
 * completed plan acceptance windows are all accepted the same way, and
 * no plan artifact or store is read.
 *
 * Rejected (typed `invalid_state`): any in-flight agent or decision
 * execution, a settled execution without its `transition_committed`,
 * `publishing_outputs`, a reached terminal, the `success`, `failed` and
 * `cleanup_failed` final states, and an incoherent wait/cursor/history
 * shape. The planning-acceptance entrypoint additionally rejects every
 * boundary whose unbound execution is not a settled planning agent
 * execution on the cursor.
 *
 * `next_execution_index` is `executions.length + 1` — the global index
 * agent activations share with decision executions, so activation
 * directory numbers may skip after a decision; the planning-acceptance
 * projection carries `planning_execution_index` (the unbound planning
 * execution's global index) instead. No future activation leaf is
 * checked or reserved here.
 *
 * Failure contract (closed, typed, classified by validation phase — never
 * by message text): `PipelineV2RuntimeContextRestoreError` carries the
 * immutable `reason` — `invalid_state` (schema v7 validation or a
 * non-resumable boundary), `pipeline_mismatch` (durable pipeline/input/
 * output declaration metadata, run-id binding or compiled-transition
 * history mismatch), `run_layout_invalid` (run root/project/data/inputs
 * structure), `run_input_modified` (a fixed input object, kind, digest,
 * JSON or schema) or `accepted_output_modified` (a fixed accepted output
 * object, kind, digest, JSON or schema). Unexpected programmer errors
 * propagate unchanged and are never masked. Diagnostics are content-free:
 * no file
 * or JSON bodies, no facts, prompts, env values or credentials, no
 * original user paths, and no malformed-JSON parser fragments.
 */

export type PipelineV2RuntimeContextRestoreFailureReason =
  | "invalid_state"
  | "pipeline_mismatch"
  | "run_layout_invalid"
  | "run_input_modified"
  | "accepted_output_modified"
  | "artifact_missing"
  | "artifact_modified";

export class PipelineV2RuntimeContextRestoreError extends Error {
  readonly reason: PipelineV2RuntimeContextRestoreFailureReason;

  constructor(reason: PipelineV2RuntimeContextRestoreFailureReason, message: string) {
    super(message);
    this.name = "PipelineV2RuntimeContextRestoreError";
    this.reason = reason;
  }
}

export interface RestoredPipelineV2RuntimeContext {
  readonly state: PipelineV2RunState;
  readonly run_inputs: RunInputsSnapshot;
  readonly accepted_outputs: readonly AcceptedStateOutput[];
  readonly cursor: {
    readonly current_state: string;
    readonly transition_count: number;
  };
  readonly next_execution_index: number;
}

/**
 * The read-only context restored at the settled-but-unbound planning
 * acceptance boundary: the same trusted runtime objects as the resume
 * context, with the unbound planning execution's global index instead of
 * a next-execution index (at this boundary no further execution can
 * start; the plan acceptance consumes the boundary). The restore
 * classifies no acceptance window and reads no plan artifacts or stores
 * — it only re-establishes the trusted data the acceptance layer needs.
 */
export interface RestoredPipelineV2PlanningAcceptanceContext {
  readonly state: PipelineV2RunState;
  readonly run_inputs: RunInputsSnapshot;
  readonly accepted_outputs: readonly AcceptedStateOutput[];
  readonly cursor: {
    readonly current_state: string;
    readonly transition_count: number;
  };
  readonly planning_execution_index: number;
}

function restoreError(
  reason: PipelineV2RuntimeContextRestoreFailureReason,
  message: string,
): PipelineV2RuntimeContextRestoreError {
  return new PipelineV2RuntimeContextRestoreError(reason, message);
}

function deepFreeze<T>(value: T): T {
  if (Array.isArray(value)) {
    for (const entry of value) {
      deepFreeze(entry);
    }
    Object.freeze(value);
    return value;
  }
  if (value !== null && typeof value === "object") {
    for (const child of Object.values(value)) {
      deepFreeze(child);
    }
    Object.freeze(value);
  }
  return value;
}

function describeKind(info: Stats): string {
  return info.isSymbolicLink()
    ? "a symbolic link"
    : info.isDirectory()
      ? "a directory"
      : info.isFile()
        ? "a regular file"
        : info.isFIFO()
          ? "a FIFO"
          : info.isSocket()
            ? "a unix socket"
            : "an unexpected object";
}

/**
 * Structural layout check of one fixed restore path: an existing real
 * non-symlink directory that canonically resolves to exactly its own
 * declared path (canonical identity), optionally with the orchestrator
 * mode enforced. Never created, chmodded, repaired or removed.
 */
async function requireRestoreDirectory(
  path: string,
  what: string,
  mode: number | undefined,
): Promise<void> {
  let info: Stats;
  try {
    info = await lstat(path);
  } catch (cause) {
    if (isErrnoException(cause, "ENOENT")) {
      throw restoreError("run_layout_invalid", `${what} does not exist`);
    }
    throw restoreError("run_layout_invalid", `${what} could not be inspected`);
  }
  if (info.isSymbolicLink() || !info.isDirectory()) {
    throw restoreError("run_layout_invalid", `${what} exists but is ${describeKind(info)}`);
  }
  if (mode !== undefined && (info.mode & 0o7777) !== mode) {
    throw restoreError("run_layout_invalid", `${what} does not have the required mode ${mode.toString(8)}`);
  }
  let canonical: string;
  try {
    canonical = await realpath(path);
  } catch {
    throw restoreError("run_layout_invalid", `${what} cannot be canonicalized`);
  }
  if (canonical !== path) {
    throw restoreError("run_layout_invalid", `${what} does not resolve to its canonical path`);
  }
}

/**
 * The resumable-boundary check: a narrower resume policy on top of the
 * already validated state. It re-derives nothing the loader guarantees
 * beyond its own narrow question — which clean boundaries carry no
 * unfinished work.
 *
 * Since the production recovery increment the boundary also accepts the
 * post-commit crash windows the single recovery classifier recognizes
 * (`classifyPipelineV2ResumeRecovery`): a settled-but-unbound stage or
 * control execution awaiting its transition commit, a durably failed
 * execution awaiting the run-level failure finalization, and the
 * incomplete terminal lifecycle (a reached terminal awaiting the
 * `terminal_reached` record, the run-output publication, or the final
 * run status). The classifier is the single authority shared with the
 * coordinator's resume flow, so the restore accepts exactly the windows
 * the coordinator recovers — one authority, no second validator. A
 * classifier `pipeline-mismatch` result is surfaced as the typed
 * `pipeline_mismatch` restore reason; every other non-window shape keeps
 * the established refusal behavior byte-for-byte.
 */
function checkResumableBoundary(pipeline: ResolvedPipelineV2, state: PipelineV2RunState): void {
  const recovery = classifyPipelineV2ResumeRecovery(pipeline, state);
  if (
    recovery.kind === "transition" ||
    recovery.kind === "run-finalization" ||
    recovery.kind === "terminal" ||
    recovery.kind === "worker-settled" ||
    recovery.kind === "agent-in-flight"
  ) {
    return;
  }
  if (recovery.kind === "pipeline-mismatch") {
    throw restoreError(
      "pipeline_mismatch",
      "the settled execution's compiled transition does not resolve in the trusted pipeline",
    );
  }
  const fail = (message: string): PipelineV2RuntimeContextRestoreError =>
    restoreError("invalid_state", message);
  const clean =
    state.terminal === undefined && state.run_outputs === undefined && state.failure === undefined;
  const settled = state.executions.every((execution) =>
    execution.type === "agent"
      ? execution.phase === "cleanup_completed"
      : execution.phase === "evaluated",
  );
  const bound = state.executions.length === state.transitions.length;
  const last = state.waits[state.waits.length - 1];
  if (state.status === "active" && state.phase === "running") {
    if (!clean) {
      throw fail("the run carries a terminal, run outputs or a failure; it is not resumable");
    }
    if (!settled) {
      throw fail("the run carries an in-flight or failed execution; it is not resumable");
    }
    if (!bound) {
      throw fail("the run carries a settled execution without its committed transition; it is not resumable");
    }
    if (last !== undefined && last.response === undefined) {
      throw fail("the last wait record is still open; an active run is not resumable");
    }
    return;
  }
  if (state.status === "waiting" && state.phase === "waiting") {
    if (!clean) {
      throw fail("a waiting run must not carry a terminal, run outputs or a failure");
    }
    if (!settled) {
      throw fail("a waiting run carries an in-flight or failed execution; it is not resumable");
    }
    if (!bound) {
      throw fail("a waiting run carries a settled execution without its committed transition; it is not resumable");
    }
    if (last === undefined || last.response !== undefined) {
      throw fail("a waiting run must carry an open last wait record");
    }
    return;
  }
  throw fail(
    "the run is not on a resumable clean boundary; only an active running run without unfinished work or a waiting run is restorable",
  );
}

/**
 * The planning-acceptance-boundary check: a narrower policy on top of the
 * already validated state. The boundary is the settled-but-unbound
 * planning execution the run plan acceptance consumes: the run is active
 * and running, carries no terminal, run outputs or failure, every
 * execution is settled, exactly one execution lacks its committed
 * transition, that execution is an agent planning execution
 * (`cleanup_completed`, no iteration index) sitting exactly on the
 * durable cursor, and the last wait — if any — is already answered. The
 * compiled correspondence of the recorded planning role is verified by
 * the shared execution-role chain below (before any filesystem access),
 * so this check stays a pure state-shape policy and no compiled-metadata
 * query is duplicated. The task and plan ledgers are not interpreted:
 * fresh, partial and completed plan acceptance windows are all accepted
 * the same way.
 */
function checkPlanningAcceptanceBoundary(_pipeline: ResolvedPipelineV2, state: PipelineV2RunState): void {
  const fail = (message: string): PipelineV2RuntimeContextRestoreError =>
    restoreError("invalid_state", message);
  const clean =
    state.terminal === undefined && state.run_outputs === undefined && state.failure === undefined;
  const settled = state.executions.every((execution) =>
    execution.type === "agent"
      ? execution.phase === "cleanup_completed"
      : execution.phase === "evaluated",
  );
  if (state.status !== "active" || state.phase !== "running") {
    throw fail(
      "the run is not active and running; it is not on a planning acceptance boundary",
    );
  }
  if (!clean) {
    throw fail(
      "the run carries a terminal, run outputs or a failure; it is not on a planning acceptance boundary",
    );
  }
  if (!settled) {
    throw fail(
      "the run carries an in-flight or failed execution; it is not on a planning acceptance boundary",
    );
  }
  if (state.executions.length !== state.transitions.length + 1) {
    throw fail(
      "the run does not carry exactly one settled execution without its committed transition; it is not on a planning acceptance boundary",
    );
  }
  const last = state.executions[state.executions.length - 1]!;
  if (last.type !== "agent" || last.phase !== "cleanup_completed" || last.execution_role !== "planning") {
    throw fail(
      "the unbound execution is not a settled planning agent execution; it is not on a planning acceptance boundary",
    );
  }
  if (last.iteration_index !== undefined) {
    throw fail(
      "the unbound planning execution carries an iteration index; it is not on a planning acceptance boundary",
    );
  }
  if (last.state_id !== state.cursor.current_state) {
    throw fail(
      "the unbound planning execution does not sit on the durable cursor; it is not on a planning acceptance boundary",
    );
  }
  const lastWait = state.waits[state.waits.length - 1];
  if (lastWait !== undefined && lastWait.response === undefined) {
    throw fail(
      "the last wait record is still open; the run is not on a planning acceptance boundary",
    );
  }
}

/**
 * The exact pipeline identity and run-id binding: every identity field
 * must match `pipelineV2RunPipelineIdentity` and the run root's basename
 * must be the durable run id. The five identity fields are compared by
 * the single shared structural comparator (`pipeline_v2_identity_compare.ts`)
 * — the same comparator the compiled run-plan acceptance verifier uses —
 * with this module's field messages kept byte-identical and in the same
 * fixed field order.
 */
const IDENTITY_FIELD_MESSAGES: Record<PipelineV2RunIdentityField, string> = {
  schema_version: "the pipeline schema version differs",
  bundle_root: "the canonical bundle root differs",
  execution_snapshot_sha256: "the execution snapshot digest differs",
  entry_state: "the entry state differs",
  max_transitions: "the transition budget differs",
};

function checkPipelineIdentity(
  pipeline: ResolvedPipelineV2,
  state: PipelineV2RunState,
  runRoot: string,
): void {
  const expected = pipelineV2RunPipelineIdentity(pipeline);
  const actual = state.pipeline;
  const mismatch = (what: string): PipelineV2RuntimeContextRestoreError =>
    restoreError("pipeline_mismatch", `the durable run state was created for a different pipeline: ${what}`);
  const comparison = comparePipelineV2RunIdentity(expected, actual);
  if (comparison.kind === "mismatch") {
    throw mismatch(IDENTITY_FIELD_MESSAGES[comparison.field]);
  }
  if (basename(runRoot) !== state.run_id) {
    throw restoreError(
      "pipeline_mismatch",
      "the run root does not belong to this run",
    );
  }
}

interface DeclaredPipelineStateRef {
  readonly id: string;
  readonly type: string;
  readonly outputIds: readonly string[];
}

function declaredStates(pipeline: ResolvedPipelineV2): Map<string, DeclaredPipelineStateRef> {
  const map = new Map<string, DeclaredPipelineStateRef>();
  for (const state of pipeline.states) {
    map.set(state.id, {
      id: state.id,
      type: state.type,
      outputIds: state.type === "agent" ? state.outputs.map((port) => port.id) : [],
    });
  }
  return map;
}

/**
 * Reconstruct the accepted-history records from `state.executions` only.
 * Every agent execution's durable output set must exactly equal the
 * declared output ports of its state in declaration order; decision
 * executions add nothing. The record carries no type, path or summary —
 * the fixed location and declared type are derived during validation.
 */
function reconstructAcceptedRecords(
  pipeline: ResolvedPipelineV2,
  state: PipelineV2RunState,
): AcceptedStateOutput[] {
  const declared = declaredStates(pipeline);
  const records: AcceptedStateOutput[] = [];
  for (const execution of state.executions) {
    if (execution.type === "decision") {
      continue;
    }
    const pipelineState = declared.get(execution.state_id);
    if (pipelineState === undefined || pipelineState.type !== "agent") {
      throw restoreError(
        "pipeline_mismatch",
        `the durable run state records an execution for ${JSON.stringify(execution.state_id)} which the trusted pipeline does not declare as an agent state`,
      );
    }
    const declaredIds = pipelineState.outputIds;
    const durableOutputs = execution.outputs;
    if (durableOutputs === undefined) {
      // A durably failed execution never reached output acceptance: the
      // recovery window F0 restores it without accepted records. The
      // loader guarantees the failure reason on the failed phase, so the
      // shape is authoritative, not a partial activation.
      if (execution.phase === "failed") {
        continue;
      }
      if (declaredIds.length > 0) {
        throw restoreError(
          "invalid_state",
          `the settled agent execution for ${JSON.stringify(execution.state_id)} records no accepted outputs while the state declares output ports`,
        );
      }
      continue;
    }
    const durableIds = durableOutputs.map((output) => output.id);
    const exact =
      durableIds.length === declaredIds.length &&
      durableIds.every((id, index) => id === declaredIds[index]);
    if (!exact) {
      throw restoreError(
        "pipeline_mismatch",
        `the durable accepted outputs of agent state ${JSON.stringify(execution.state_id)} do not match the declared output ports in declaration order`,
      );
    }
    for (const output of durableOutputs) {
      records.push({
        state: execution.state_id,
        output: output.id,
        activation_index: execution.index,
        digest: output.digest,
      });
    }
  }
  return records;
}

/**
 * The compiled-history verification: the compiled cursor replay of the
 * already validated state. Every durable transition must equal the exact
 * step the compiled pipeline produces for the walked cursor state and the
 * recorded outcome — resolved through the single `compiledTransitionFor`
 * the engine itself uses, so execution and verification share one
 * `outcome -> {to, transition_index}` implementation. The replay is the
 * same joint graph-transition + answered-wait replay the state loader
 * proves positionally, read here against the trusted compiled pipeline:
 * on every boundary the wait journal is replayed in journal order BEFORE
 * the boundary's graph transition — an answered wait moves the replay
 * cursor to the selected action's target, which must be a state the
 * trusted compiled pipeline declares, without consuming the transition
 * budget, while an unanswered wait moves nothing (its admissibility and
 * position are already proven by the schema loader) — and only then is
 * the boundary's transition resolved from the moved cursor. A structurally
 * coherent journal that names an outcome with a different target or
 * transition index (or an undeclared outcome), or routes a selected wait
 * action to a state outside the compiled pipeline, is incompatible with
 * the trusted pipeline and is rejected before any filesystem access.
 * Diagnostics carry only the transition ordinal and the already validated
 * safe identifiers, never raw objects or bodies.
 */
function verifyCompiledTransitionHistory(
  pipeline: ResolvedPipelineV2,
  state: PipelineV2RunState,
): void {
  const mismatch = (what: string): PipelineV2RuntimeContextRestoreError =>
    restoreError(
      "pipeline_mismatch",
      `the durable transition history is incompatible with the compiled pipeline: ${what}`,
    );
  const declaredStateIds = new Set(pipeline.states.map((declared) => declared.id));
  let cursor = pipeline.entry_state;
  for (let ordinal = 0; ordinal <= state.transitions.length; ordinal++) {
    // The joint replay: the boundary's waits move the compiled replay
    // cursor before the boundary's graph transition is resolved, in the
    // journal order the loader proves positionally.
    for (const wait of state.waits) {
      if (wait.transition_count !== ordinal) {
        continue;
      }
      if (wait.state_id !== cursor) {
        throw mismatch(
          `wait ${wait.index} anchors at ${JSON.stringify(wait.state_id)}, but the compiled replay cursor is ${JSON.stringify(cursor)}`,
        );
      }
      const response = wait.response;
      if (response === undefined) {
        continue;
      }
      const selected = wait.actions.find((action) => action.id === response.action_id);
      if (selected === undefined) {
        throw mismatch(
          `wait ${wait.index} carries a response for action ${JSON.stringify(response.action_id)}, which the wait does not declare`,
        );
      }
      if (!declaredStateIds.has(selected.to)) {
        throw mismatch(
          `wait ${wait.index} routes the selected action ${JSON.stringify(selected.id)} to ${JSON.stringify(selected.to)}, which the compiled pipeline does not declare`,
        );
      }
      cursor = selected.to;
    }
    if (ordinal === state.transitions.length) {
      break;
    }
    const transition = state.transitions[ordinal]!;
    let expected;
    try {
      expected = compiledTransitionFor(pipeline, cursor, transition.outcome);
    } catch (cause) {
      if (cause instanceof PipelineExecutionError) {
        throw mismatch(
          `transition ${ordinal + 1} from ${JSON.stringify(cursor)} carries outcome ${JSON.stringify(transition.outcome)}, which the compiled pipeline does not resolve`,
        );
      }
      throw cause;
    }
    if (
      transition.from !== expected.from ||
      transition.outcome !== expected.outcome ||
      transition.to !== expected.to ||
      transition.index !== expected.transition_index
    ) {
      throw mismatch(
        `transition ${ordinal + 1} from ${JSON.stringify(transition.from)} with outcome ${JSON.stringify(transition.outcome)} does not match the compiled transition to ${JSON.stringify(expected.to)}`,
      );
    }
    cursor = expected.to;
  }
  if (cursor !== state.cursor.current_state) {
    throw mismatch(
      `the replayed cursor ${JSON.stringify(cursor)} does not match the durable cursor ${JSON.stringify(state.cursor.current_state)}`,
    );
  }
  if (state.cursor.transition_count !== state.transitions.length) {
    throw mismatch(
      `the durable transition count ${state.cursor.transition_count} does not match ${state.transitions.length} recorded transitions`,
    );
  }
}

/**
 * The compiled execution-role verification: every durable execution's
 * recorded role must be exactly the role the trusted pipeline's compiled
 * orchestration metadata assigns to its state (no inference, no default),
 * and a stage execution must be a member of the admissible candidate set
 * the shared open-iteration resolver computes for its start boundary,
 * recorded iteration index and compiled stage template. Every stage
 * generation's template binding must name a declared compiled stage
 * template. Runs strictly after the compiled-transition verification and
 * before any filesystem access, so a structurally valid but
 * compiled-incompatible role/iteration projection never touches the run
 * root. There is no second cursor replay here: the loader already proved
 * the lifecycle timeline positionally; this check adds only the
 * correspondence to the compiled orchestration metadata, resolved through
 * the single shared role/template resolvers and the shared
 * membership predicate. The verifier claims no generation of its own:
 * when several generations are indistinguishable at the start boundary
 * (typically a reused template), membership in the shared candidate set
 * is the entire check; the absence of any matching candidate is the
 * `pipeline_mismatch`.
 */
function verifyCompiledExecutionRoles(
  pipeline: ResolvedPipelineV2,
  state: PipelineV2RunState,
): void {
  const mismatch = (what: string): PipelineV2RuntimeContextRestoreError =>
    restoreError(
      "pipeline_mismatch",
      `the durable execution roles are incompatible with the compiled pipeline: ${what}`,
    );
  for (const execution of state.executions) {
    let compiled;
    try {
      compiled = compiledExecutionRoleFor(pipeline, execution.state_id);
    } catch (cause) {
      if (cause instanceof PipelineV2OrchestrationError) {
        throw mismatch(
          `execution ${execution.index} runs state ${JSON.stringify(execution.state_id)}, for which the compiled orchestration declares no execution role`,
        );
      }
      throw cause;
    }
    if (compiled.role !== execution.execution_role) {
      throw mismatch(
        `execution ${execution.index} records the ${JSON.stringify(execution.execution_role)} role, but the compiled orchestration assigns the ${JSON.stringify(compiled.role)} role to ${JSON.stringify(execution.state_id)}`,
      );
    }
    if (compiled.role === "stage") {
      // The recorded `iteration_index` restarts at 1 in every generation and
      // is therefore not a global identifier, so the projection is verified
      // as membership in the shared candidate set computed over the unified
      // positional interval, the recorded index and the compiled stage
      // template. When several generations — typically a reused template —
      // are indistinguishable at the start boundary, membership still holds
      // and no generation is claimed; the absence of any matching candidate
      // is the mismatch. A stage execution without a recorded index is
      // fail-closed (the loader proves it present; the verifier never
      // silently drops the index filter).
      const recorded = execution.iteration_index;
      if (recorded === undefined) {
        throw mismatch(
          `execution ${execution.index} runs the stage role without a recorded iteration index`,
        );
      }
      if (!pipelineV2StageIterationMembershipAt(state, execution.index - 1, recorded, compiled.stage_template)) {
        throw mismatch(
          `execution ${execution.index} records iteration ${execution.iteration_index}, but no stage iteration open at its start boundary matches the stage template ${JSON.stringify(compiled.stage_template)}`,
        );
      }
    }
  }
  for (const generation of state.generations) {
    try {
      compiledStageTemplateFor(pipeline, generation.template_id);
    } catch (cause) {
      if (cause instanceof PipelineV2OrchestrationError) {
        throw mismatch(
          `generation ${generation.index} binds stage template ${JSON.stringify(generation.template_id)}, which the compiled pipeline does not declare`,
        );
      }
      throw cause;
    }
  }
}

/**
 * Validate the durable inputs against the declared pipeline inputs and
 * build the exact restoration expectations, carrying each declaring
 * input's compiled schema for the JSON revalidation.
 */
function buildRunInputExpectations(
  pipeline: ResolvedPipelineV2,
  state: PipelineV2RunState,
): RunInputSnapshotExpectation[] {
  if (state.inputs.length !== pipeline.inputs.length) {
    throw restoreError(
      "pipeline_mismatch",
      "the durable run state records a different number of pipeline inputs",
    );
  }
  return state.inputs.map((durable, index) => {
    const declared = pipeline.inputs[index];
    if (declared === undefined || durable.id !== declared.id) {
      throw restoreError(
        "pipeline_mismatch",
        "the durable run state inputs do not match the declared pipeline inputs in declaration order",
      );
    }
    if (durable.type !== declared.type) {
      throw restoreError(
        "pipeline_mismatch",
        `pipeline input ${JSON.stringify(durable.id)} declares a different type in the durable state`,
      );
    }
    if (durable.protected !== declared.protected) {
      throw restoreError(
        "pipeline_mismatch",
        `pipeline input ${JSON.stringify(durable.id)} declares a different protection flag in the durable state`,
      );
    }
    return {
      id: durable.id,
      type: durable.type,
      protected: durable.protected,
      digest: durable.digest,
      declaredSchema: declared.schema,
    };
  });
}

/**
 * Map one typed data-plane failure of the restoration helpers onto the
 * restore contract by reason only. Runtime reasons outside the restore
 * set are unexpected programmer errors and propagate unchanged.
 */
function mapTypedRuntimeFailure(cause: PipelineV2RuntimeError): PipelineV2RuntimeContextRestoreError | undefined {
  switch (cause.reason) {
    case "run_input_modified":
      return restoreError("run_input_modified", cause.message);
    case "accepted_output_modified":
      return restoreError("accepted_output_modified", cause.message);
    default:
      return undefined;
  }
}

/**
 * The single shared restore core: one trust gate, one state validator,
 * the parameterized boundary policy, one identity/run-root binding, one
 * compiled transition replay, one execution-role verification, the
 * read-only layout checks, the provenance-backed input restoration and
 * the one accepted-history reconstruction and verification. Both public
 * entrypoints differ only in the boundary policy they pass and in the
 * final projection they build from the same core result — there is no
 * second restore mechanism.
 */
async function restoreContextCore(
  pipeline: ResolvedPipelineV2,
  state: unknown,
  runRoot: string,
  checkBoundary: (pipeline: ResolvedPipelineV2, state: PipelineV2RunState) => void,
): Promise<{
  validated: PipelineV2RunState;
  runInputs: RunInputsSnapshot;
  acceptedOutputs: AcceptedStateOutput[];
}> {
  // 1. The trust gate is the very first action: no state read, no run-root
  //    access, no filesystem call, no Proxy evaluation before it.
  requireResolvedPipelineV2Provenance(pipeline, "pipeline v2 runtime context restoration");
  // 2. The single state validator produces the normalized deep-frozen
  //    snapshot the context carries.
  let validated: PipelineV2RunState;
  try {
    validated = validatePipelineV2RunState(state);
  } catch (cause) {
    if (cause instanceof PipelineV2StateError) {
      throw restoreError("invalid_state", "the durable run state is not a valid state schema v7 document");
    }
    throw cause;
  }
  // 3. The narrower boundary policy of the calling entrypoint.
  checkBoundary(pipeline, validated);
  // 4. The exact pipeline identity plus the run-id binding.
  checkPipelineIdentity(pipeline, validated, runRoot);
  // 5. The compiled-history verification: every durable transition must
  //    equal the step the compiled pipeline itself produces — strictly
  //    before any filesystem access, so a structurally valid but
  //    compiled-incompatible journal never touches the run root.
  verifyCompiledTransitionHistory(pipeline, validated);
  verifyCompiledExecutionRoles(pipeline, validated);
  const terminalMismatch = compiledTerminalResultMismatch(pipeline, validated);
  if (terminalMismatch !== null) {
    throw restoreError("pipeline_mismatch", terminalMismatch);
  }
  // 6. The run-root layout, strictly read-only.
  if (typeof runRoot !== "string" || !isAbsolute(runRoot)) {
    throw restoreError("run_layout_invalid", "the run root must be an absolute path");
  }
  await requireRestoreDirectory(runRoot, "the run root", undefined);
  const runRootCanonical = runRoot;
  const projectRoot = `${runRootCanonical}/project`;
  await requireRestoreDirectory(projectRoot, "the run project directory", undefined);
  const projectRootCanonical = await realpath(projectRoot);
  const dataRoot = `${runRootCanonical}/data`;
  await requireRestoreDirectory(dataRoot, "the run data directory", 0o700);
  const inputsRoot = `${dataRoot}/inputs`;
  await requireRestoreDirectory(inputsRoot, "the run inputs directory", 0o700);
  // 7. The provenance-backed run-input snapshot restoration.
  let runInputs: RunInputsSnapshot;
  try {
    runInputs = await mintRestoredRunInputsSnapshot(
      pipeline,
      runRootCanonical,
      projectRootCanonical,
      buildRunInputExpectations(pipeline, validated),
    );
  } catch (cause) {
    if (cause instanceof PipelineV2RuntimeError) {
      const mapped = mapTypedRuntimeFailure(cause);
      if (mapped !== undefined) {
        throw mapped;
      }
    }
    throw cause;
  }
  // 8.+9. The accepted-history reconstruction and its full validation
  //    through the single existing chain — fixed paths, kinds, digests and
  //    JSON schemas of every record, including old non-winning ones.
  const acceptedOutputs = reconstructAcceptedRecords(pipeline, validated);
  try {
    await verifyRestoredAcceptedHistory(pipeline, runRootCanonical, acceptedOutputs);
  } catch (cause) {
    if (cause instanceof PipelineV2RuntimeError) {
      const mapped = mapTypedRuntimeFailure(cause);
      if (mapped !== undefined) {
        throw mapped;
      }
    }
    if (cause instanceof PipelineV2StateError) {
      throw restoreError("invalid_state", "the durable accepted history is not coherent");
    }
    if (cause instanceof PipelineError) {
      // Record-shape or coherence failures of a restoration-built history
      // mean forged durable state, not a data-plane modification.
      throw restoreError("invalid_state", "the durable accepted history is not coherent with the trusted pipeline");
    }
    throw cause;
  }
  // 10. The worker-log artifact verification (schema v9): every recorded
  //     binding must match its immutable run-root artifact byte-exactly,
  //     an unavailable binding must have no artifact, and the logs
  //     namespace must carry no unexpected entries. Artifacts of
  //     null-binding agent executions are tolerated as publish-then-bind
  //     orphans (the recovery adopts them); they are not verified here.
  const requiredLogIndexes: number[] = [];
  const toleratedLogIndexes: number[] = [];
  for (const execution of validated.executions) {
    if (execution.type !== "agent") {
      continue;
    }
    if (execution.worker_log !== null && execution.worker_log.status !== "unavailable") {
      requiredLogIndexes.push(execution.index);
    } else if (execution.worker_log === null) {
      toleratedLogIndexes.push(execution.index);
    }
  }
  // The one shared integrity verification (single owner in the worker-log
  // store): every captured/truncated binding must match its artifact,
  // tolerated orphans must be undamaged, and the namespace must carry no
  // unexpected entry. The typed defect maps onto the restore's closed
  // reasons here.
  const defect = await verifyPipelineV2WorkerLogBindings(
    runRootCanonical,
    validated.executions,
  );
  if (defect !== null) {
    if (defect.kind === "missing") {
      throw restoreError("artifact_missing", "the recorded worker log artifact is missing");
    }
    throw restoreError("artifact_modified", "the worker log artifact does not match its durable binding");
  }
  // 11. The project provenance manifest verification (schema v10): the
  //     stored artifact must exist, be canonical and match its durable
  //     binding (digest, entry count, copy policy version) — a provenance
  //     integrity violation is a typed refusal, never a repair. Before the
  //     first worker activation (no durable execution exists yet) the
  //     initial workspace baseline is additionally verified against the
  //     manifest; after a first activation the workspace is worker-mutable
  //     by contract and the manifest stays provenance, not a workspace
  //     invariant.
  const storedManifest = await loadPipelineV2ProjectProvenance(runRootCanonical).catch(
    (cause: unknown): PreparedPipelineV2ProjectProvenance => {
      if (cause instanceof PipelineV2ProjectProvenanceStoreError) {
        if (cause.reason === "conflict") {
          throw restoreError("artifact_modified", "the project provenance manifest does not match its durable binding");
        }
        if (cause.reason === "invalid_layout") {
          throw restoreError("run_layout_invalid", "the run provenance layout is invalid");
        }
      }
      if (cause instanceof PipelineV2ProjectProvenanceError) {
        throw restoreError("artifact_modified", "the project provenance manifest is not a valid provenance document");
      }
      throw cause;
    },
  );
  if (storedManifest === null) {
    throw restoreError("artifact_missing", "the project provenance manifest does not exist");
  }
  try {
    requireProvenanceBindingMatch(storedManifest, validated.project_provenance);
  } catch {
    throw restoreError("artifact_modified", "the project provenance manifest does not match its durable binding");
  }
  if (validated.executions.length === 0) {
    try {
      await verifyPipelineV2InitialProjectWorkspace(projectRootCanonical, storedManifest);
    } catch (cause) {
      if (cause instanceof PipelineV2ProjectProvenanceError) {
        throw restoreError("artifact_modified", "the initial run workspace does not match its provenance baseline");
      }
      throw cause;
    }
  }
  return { validated, runInputs, acceptedOutputs };
}

export async function restorePipelineV2RuntimeContext(
  pipeline: ResolvedPipelineV2,
  state: unknown,
  runRoot: string,
): Promise<RestoredPipelineV2RuntimeContext> {
  const core = await restoreContextCore(pipeline, state, runRoot, checkResumableBoundary);
  // The deep-frozen, content-free result. The cursor is a copy of the
  // validated durable cursor; the next execution index counts every
  // execution (agent activations share the global index with decision
  // executions, so activation directory numbers may skip).
  return deepFreeze({
    state: core.validated,
    run_inputs: core.runInputs,
    accepted_outputs: core.acceptedOutputs,
    cursor: {
      current_state: core.validated.cursor.current_state,
      transition_count: core.validated.cursor.transition_count,
    },
    next_execution_index: core.validated.executions.length + 1,
  });
}

export async function restorePipelineV2PlanningAcceptanceContext(
  pipeline: ResolvedPipelineV2,
  state: unknown,
  runRoot: string,
): Promise<RestoredPipelineV2PlanningAcceptanceContext> {
  const core = await restoreContextCore(pipeline, state, runRoot, checkPlanningAcceptanceBoundary);
  // The boundary check guarantees exactly one unbound execution and that
  // it is the settled planning agent execution on the durable cursor.
  const planningExecution = core.validated.executions[core.validated.executions.length - 1]!;
  return deepFreeze({
    state: core.validated,
    run_inputs: core.runInputs,
    accepted_outputs: core.acceptedOutputs,
    cursor: {
      current_state: core.validated.cursor.current_state,
      transition_count: core.validated.cursor.transition_count,
    },
    planning_execution_index: planningExecution.index,
  });
}
