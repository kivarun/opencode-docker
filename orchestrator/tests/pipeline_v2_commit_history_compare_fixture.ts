/**
 * The dedicated reducer-valid compare fixture for the S5 iteration-comparison
 * corrective round (F7 backing). Not a test file — the test suites import
 * these helpers so that no test file ever imports another test file
 * (transitive re-evaluation would duplicate test registration under the
 * file-level isolated parallel runner).
 *
 * The fixture replays a complete, reducer-valid pipeline-v2 lifecycle whose
 * identity and execution-binding records are exactly the paired projections
 * the two compare streams will serve:
 *
 *   generation 1 / iteration 1  -> executions 2..5   (task-1 r1, decision exec 4)
 *   generation 1 / iteration 2  -> executions 6..9   (task-1 r1 again — the
 *                                   repeated task identity, decision exec 8)
 *   generation 2 / iteration 1  -> executions 11..13 (task-1 r2, decision exec 13)
 *   planning executions 1 and 10 -> unbound; execution 10 is the replanning
 *   execution durably bound to the still-open generation 1 at its start.
 *
 * The run ends at terminal success with generation 2 / iteration 1 still open
 * (the F6 historical-context fixture), every decision execution is a stage
 * execution with the F7 binding shape, and the stage-task manifest digests
 * equal the durable task-ledger digests while the body digests stay
 * independent.
 */
import type { PipelineV2RunPipelineIdentity, PipelineV2RunCommand } from "../src/pipeline_v2_state.ts";
import {
  IDENTITY,
  hex,
  planningLadder,
  transition,
} from "./pipeline_v2_commit_history_fixture.ts";

/** The compare identity: the shared identity with a budget for the fourteen committed transitions. */
export const COMPARE_IDENTITY: PipelineV2RunPipelineIdentity = { ...IDENTITY, max_transitions: 32 };

/** A transition committed with the decision execution's recorded outcome. */
function decisionTransition(
  from: string,
  outcome: string,
  to: string,
  executionIndex: number,
  transitionIndex: number,
): PipelineV2RunCommand {
  return {
    kind: "transition_committed",
    step: { from, outcome, to, transition_index: transitionIndex },
    executionIndex,
  };
}

const V2_PROJECT_PROVENANCE_BINDING = { digest: "e".repeat(64), entry_count: 1, copy_policy_version: 1 as const };
const V2_PROFILE_EPOCH_BINDING = { digest: "d".repeat(64), profile_count: 1 };

export const COMPARE_RUN_ID = "run-compare-fixture";

/** task-1 revision 1 manifest digest (== the durable ledger sha256). */
export const TASK1_R1_SHA = hex("0");
/** task-1 revision 1 body digest (independent of the manifest digest). */
export const TASK1_R1_BODY = hex("1");
/** task-1 revision 2 manifest digest (== the durable ledger sha256). */
export const TASK1_R2_SHA = hex("2");
/** task-1 revision 2 body digest. */
export const TASK1_R2_BODY = hex("3");
/** decision input digests of executions 4, 8 and 13. */
export const DECISION_INPUT_IT1 = hex("4");
export const DECISION_INPUT_IT2 = hex("5");
export const DECISION_INPUT_GEN2 = hex("6");
/** accepted plan revisions 1 and 2. */
export const PLAN_R1_SHA = hex("7");
export const PLAN_R2_SHA = hex("8");
/** wait request digests. */
export const WAIT1_REQUEST = hex("b");
export const WAIT2_REQUEST = hex("c");
/** accepted wait intents. */
export const INTENT1_SHA = hex("9");
export const INTENT2_SHA = hex("a");
/** recorded response digests. */
export const RESPONSE1_SHA = hex("d");
export const RESPONSE2_SHA = hex("e");

const TASK_R1 = { id: "task-1", revision: 1, manifest: TASK1_R1_SHA, body: TASK1_R1_BODY };
const TASK_R2 = { id: "task-1", revision: 2, manifest: TASK1_R2_SHA, body: TASK1_R2_BODY };

/** A stage agent ladder over the implement/review/relay states with the optional stage-task binding. */
function stageAgentLadder(
  stateId: string,
  task: { id: string; revision: number; manifest: string; body: string } | null,
  execSession: string,
  toolSession: string,
  iteration: number,
): PipelineV2RunCommand[] {
  return [
    { kind: "start_agent_execution", stateId, profile: "coder", executionRole: "stage", iterationIndex: iteration },
    {
      kind: "agent_data_prepared",
      ...(task === null
        ? {}
        : {
            stageTask: {
              taskId: task.id,
              taskRevision: task.revision,
              taskManifestSha256: task.manifest,
              bodySha256: task.body,
            },
          }),
    },
    { kind: "agent_execution_session_created", sessionId: execSession },
    { kind: "agent_tool_session_created", sessionId: toolSession },
    { kind: "agent_running" },
    { kind: "agent_outputs_accepted", outputs: [{ id: "report", digest: hex("f") }], workerLog: { status: "unavailable" } },
    { kind: "agent_cleanup_completed" },
  ];
}

/** A stage-role decision execution bound to the open generation and iteration. */
function decisionExecution(
  inputDigest: string,
  outcome: string,
  decision: string,
  ruleId: string,
  transitionIndex: number,
  executionIndex: number,
  iteration: number,
  activeConstraintIds: readonly string[] = [],
): PipelineV2RunCommand[] {
  return [
    { kind: "start_decision_execution", stateId: "review_gate", inputDigest, executionRole: "stage", iterationIndex: iteration },
    {
      kind: "decision_evaluated",
      result: { status: "selected", outcome, decision, rule_id: ruleId, active_constraint_ids: [...activeConstraintIds] },
    },
    decisionTransition("review_gate", outcome, "relay", executionIndex, transitionIndex),
  ];
}

/**
 * The three-pair compare lifecycle: every command is reducer-valid (the shape
 * was proven through the real schema-v13 reducer), the execution indexes are
 * the shared global counter across agent and decision executions, and the
 * transition indexes are sequential from 1.
 */
export function lifecycleCompareCommands(options: { reviewCarriesTask?: boolean } = {}): PipelineV2RunCommand[] {
  const reviewTaskIt1 = options.reviewCarriesTask === true ? TASK_R1 : null;
  const reviewTaskGen2 = options.reviewCarriesTask === true ? TASK_R2 : null;
  return [
    { kind: "create_run", runId: COMPARE_RUN_ID, pipeline: COMPARE_IDENTITY, inputs: [], projectProvenance: V2_PROJECT_PROVENANCE_BINDING, profileEpoch: V2_PROFILE_EPOCH_BINDING },
    // execution 1: the initial planning execution (unbound)
    ...planningLadder("cp-p1", "cp-t1"),
    { kind: "task_revision_accepted", taskId: "task-1", revision: 1, taskSha256: TASK1_R1_SHA },
    { kind: "plan_revision_accepted", planRevision: 1, planSha256: PLAN_R1_SHA, originExecution: 1 },
    { kind: "stage_generation_opened", stageId: "stage-1", stagePosition: 1, templateId: "development", planSha256: PLAN_R1_SHA, initialBudget: 2, transitionCount: 0 },
    { kind: "stage_iteration_opened", generationIndex: 1, iterationIndex: 1, transitionCount: 0 },
    transition("architect", "implement", 1, 1),
    // execution 2: implement, iteration 1, task-1 r1
    ...stageAgentLadder("implement", TASK_R1, "cp-s2", "cp-u2", 1),
    transition("implement", "review", 2, 2),
    // execution 3: review, iteration 1
    ...stageAgentLadder("review", reviewTaskIt1, "cp-s3", "cp-u3", 1),
    transition("review", "review_gate", 3, 3),
    // execution 4: the review_gate decision (stage role, iteration 1) -> changes_requested,
    // carrying one active-constraint child id (the D4 child-id cover)
    ...decisionExecution(DECISION_INPUT_IT1, "changes_requested", "changes_requested", "request_changes", 4, 4, 1, ["HC1"]),
    // execution 5: relay, iteration 1
    ...stageAgentLadder("relay", null, "cp-s4", "cp-u4", 1),
    transition("relay", "architect", 5, 5),
    // iteration 1 is closed by the continue-stage grant
    { kind: "run_waiting", stateId: "architect", reason: "stage_iteration_limit_exhausted", requestSha256: WAIT1_REQUEST, actions: [{ id: "continue_stage", to: "implement" }, { id: "revise_task", to: "architect" }] },
    { kind: "plan_intent_accepted", waitIndex: 1, intentSha256: INTENT1_SHA },
    { kind: "iteration_grant_recorded", generationIndex: 1, waitIndex: 1, intentSha256: INTENT1_SHA, additionalIterations: 1 },
    { kind: "stage_iteration_closed", generationIndex: 1, iterationIndex: 1, by: "grant", waitIndex: 1 },
    { kind: "wait_response_recorded", waitIndex: 1, expectedRequestSha256: WAIT1_REQUEST, actionId: "continue_stage", responseSha256: RESPONSE1_SHA },
    { kind: "stage_iteration_opened", generationIndex: 1, iterationIndex: 2, transitionCount: 5 },
    // execution 6: implement, iteration 2, the SAME task-1 r1 identity
    ...stageAgentLadder("implement", TASK_R1, "cp-s5", "cp-u5", 2),
    transition("implement", "review", 6, 6),
    // execution 7: review, iteration 2
    ...stageAgentLadder("review", reviewTaskIt1, "cp-s6", "cp-u6", 2),
    transition("review", "review_gate", 7, 7),
    // execution 8: the review_gate decision (stage role, iteration 2) -> changes_requested
    ...decisionExecution(DECISION_INPUT_IT2, "changes_requested", "changes_requested", "request_changes", 8, 8, 2),
    // execution 9: relay, iteration 2
    ...stageAgentLadder("relay", null, "cp-s7", "cp-u7", 2),
    transition("relay", "architect", 9, 9),
    // iteration 2 is closed by the revise-task replanning
    { kind: "run_waiting", stateId: "architect", reason: "stage_iteration_limit_exhausted", requestSha256: WAIT2_REQUEST, actions: [{ id: "continue_stage", to: "implement" }, { id: "revise_task", to: "architect" }] },
    { kind: "plan_intent_accepted", waitIndex: 2, intentSha256: INTENT2_SHA },
    { kind: "task_revision_accepted", taskId: "task-1", revision: 2, taskSha256: TASK1_R2_SHA, waitIndex: 2, intentSha256: INTENT2_SHA },
    { kind: "stage_iteration_closed", generationIndex: 1, iterationIndex: 2, by: "replanned", waitIndex: 2 },
    { kind: "wait_response_recorded", waitIndex: 2, expectedRequestSha256: WAIT2_REQUEST, actionId: "revise_task", responseSha256: RESPONSE2_SHA },
    // execution 10: the replanning execution, durably bound to the still-open generation 1
    ...planningLadder("cp-p2", "cp-t2"),
    { kind: "plan_revision_accepted", planRevision: 2, planSha256: PLAN_R2_SHA, originExecution: 10 },
    { kind: "stage_generation_closed", generationIndex: 1, by: "replanned" },
    { kind: "stage_generation_opened", stageId: "stage-1", stagePosition: 1, templateId: "development", planSha256: PLAN_R2_SHA, initialBudget: 2, transitionCount: 9 },
    { kind: "stage_iteration_opened", generationIndex: 2, iterationIndex: 1, transitionCount: 9 },
    transition("architect", "implement", 10, 10),
    // execution 11: implement, generation 2 iteration 1, task-1 r2
    ...stageAgentLadder("implement", TASK_R2, "cp-s8", "cp-u8", 1),
    transition("implement", "review", 11, 11),
    // execution 12: review, generation 2 iteration 1
    ...stageAgentLadder("review", reviewTaskGen2, "cp-s9", "cp-u9", 1),
    transition("review", "review_gate", 12, 12),
    // execution 13: the review_gate decision (stage role, generation 2) -> accepted
    {
      kind: "start_decision_execution",
      stateId: "review_gate",
      inputDigest: DECISION_INPUT_GEN2,
      executionRole: "stage",
      iterationIndex: 1,
    },
    {
      kind: "decision_evaluated",
      result: { status: "selected", outcome: "accepted", decision: "accepted", rule_id: "accept", active_constraint_ids: [] },
    },
    decisionTransition("review_gate", "accepted", "done", 13, 13),
    // the terminal phase with generation 2 / iteration 1 still open (F6)
    { kind: "terminal_reached", terminalStateId: "done", terminalResult: "success" },
    { kind: "run_outputs_published", outputs: [] },
    { kind: "run_succeeded" },
  ];
}

/**
 * The producer-coherent null-result prefix (round E3). The SAME
 * reducer-valid lifecycle, truncated immediately after the third decision
 * execution's `start_decision_execution` — a real reducer-valid prefix,
 * never a hand-forged document. The run is then `active`/`running` and
 * execution 13 is a genuine IN-FLIGHT decision execution:
 *
 *   - durable phase `evaluating` (the closed decision phase vocabulary is
 *     `evaluating | evaluated | failed`; the result is recorded only by
 *     `decision_evaluated`, so an evaluating execution carries none),
 *   - the identity projection carries `result: null` for it (the projector
 *     normalizes the absent durable result to null),
 *   - no `decision_active_constraint` / `decision_violated_relation`
 *     children exist for it (the projector emits children only from a
 *     recorded result),
 *   - it is durably bound to the still-open generation 2 / iteration 1.
 *
 * The accepted full-fixture lifecycle above is untouched; this is an
 * additional export for the null-decision comparison coverage.
 */
export function lifecycleCompareNullResultCommands(): PipelineV2RunCommand[] {
  const full = lifecycleCompareCommands();
  let cut = -1;
  for (let index = full.length - 1; index >= 0; index -= 1) {
    const command = full[index];
    if (command !== undefined && command.kind === "start_decision_execution") {
      cut = index;
      break;
    }
  }
  if (cut < 0) {
    throw new Error("compare fixture invariant: the lifecycle carries no decision execution");
  }
  return full.slice(0, cut + 1);
}
