import { afterAll, beforeAll, expect, test } from "bun:test";
import {
  chmod,
  lstat,
  mkdir,
  mkdtemp,
  readFile,
  readdir,
  readlink,
  rm,
  symlink,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { loadPipelineV2, type ResolvedPipelineV2 } from "../src/pipeline_v2.ts";
import {
  validatePipelineV2RunState,
  type PipelineV2RunCommand,
  type PipelineV2RunInputState,
  type PipelineV2RunState,
} from "../src/pipeline_v2_state.ts";
import { pipelineV2RunPipelineIdentity } from "../src/pipeline_v2_digest.ts";
import {
  parsePlanRevisionManifest,
  preparePlanRevisionManifest,
  prepareTaskRevisionManifest,
  type PreparedPipelineV2RunPlanRevision,
  type PreparedPipelineV2RunTaskRevision,
} from "../src/pipeline_v2_run_plan_manifests.ts";
import {
  PipelineV2RunPlanStoreError,
  publishPipelineV2PlanRevision,
  publishPipelineV2TaskRevision,
} from "../src/pipeline_v2_run_plan_store.ts";
import { PipelineV2RunStateSink } from "../src/pipeline_v2_state_sink.ts";
import { PipelineError } from "../src/pipeline.ts";
import {
  productionRunPlanRestoreOps,
  restorePipelineV2AcceptedRunPlanInternal,
  PipelineV2RunPlanRestoreError,
  type PipelineV2RunPlanRestoreOps,
} from "../src/pipeline_v2_run_plan_restore_internal.ts";
import { restorePipelineV2AcceptedRunPlan } from "../src/pipeline_v2_run_plan_restore.ts";
import { compiledStageForGenerationBinding } from "../src/pipeline_v2_generation_binding_internal.ts";
import { validateOpenStageGenerationBinding } from "../src/pipeline_v2_generation_binding_validation_internal.ts";
import { compiledPipelineV2RunPlanStageFor } from "../src/pipeline_v2_run_plan_compiled.ts";
import { compiledTransitionFor } from "../src/pipeline_engine.ts";
import {
  acceptActivationOutputs,
  evaluatePreparedDecisionState,
  prepareActivationData,
  prepareDecisionStateData,
  prepareRunProject,
  snapshotRunInputs,
  type AcceptedStateOutput,
} from "../src/pipeline_v2_runtime.ts";
import { resolvePipelineV2StageTaskContext } from "../src/pipeline_v2_stage_task.ts";
import { acceptPipelineV2RunPlanCandidate } from "../src/pipeline_v2_run_plan_controller.ts";
import { acceptPipelineV2PlanningRunPlan } from "../src/pipeline_v2_planning_run_plan_controller.ts";
import { ensurePipelineV2StageIteration } from "../src/pipeline_v2_stage_iteration_controller.ts";
import { openPipelineV2InitialStageTransition } from "../src/pipeline_v2_initial_stage_transition_controller.ts";
import { enterPipelineV2Wait } from "../src/pipeline_v2_wait_controller.ts";
import { applyPipelineV2ReviseTaskIntervention } from "../src/pipeline_v2_revise_task_intervention_controller.ts";
import { loadPipelineV2WaitIntent } from "../src/pipeline_v2_run_plan_store.ts";
import { preparePipelineV2RunPlanProposal } from "../src/pipeline_v2_run_plan_proposal.ts";
import { constructPipelineV2RunPlanCandidateFromProposal } from "../src/pipeline_v2_run_plan_construction.ts";
import { openPipelineV2ReplannedStage } from "../src/pipeline_v2_replanned_stage_controller.ts";
import { openPipelineV2ReplannedStageTransition } from "../src/pipeline_v2_replanned_stage_transition_controller.ts";
import {
  resumePipelineV2Run,
  type PipelineV2AgentRuntime,
  type PipelineV2CoordinatorControl,
} from "../src/pipeline_v2_coordinator.ts";
import { resumePipelineV2RunAfterPlanningRunPlanHandoff } from "../src/pipeline_v2_planning_run_plan_resume_controller.ts";
import { preparePipelineV2RunPlanCandidate } from "../src/pipeline_v2_run_plan_candidate.ts";
import { startRoleArgs } from "./pipeline_v2_state_fixtures.ts";

const RUN_ID = "hist-generation-run";
const PROTECTED_DIGEST = "a".repeat(64);
const V2_PROFILE_EPOCH_BINDING = { digest: "d".repeat(64), profile_count: 1 };
const V2_PROJECT_PROVENANCE_BINDING = {
  digest: "e".repeat(64),
  entry_count: 1,
  copy_policy_version: 1 as const,
};

const HISTORICAL_PIPELINE = `
schema_version: 2
entry_state: architect
max_transitions: 40

inputs:
  - id: task
    type: file
    protected: true

outputs: []

orchestration:
  stage_templates:
    - id: development
      entry_state: dev_entry
  execution_roles:
    - state_id: architect
      role: planning
      plan_output: plan
      stage_wait:
        reason: stage_iteration_completed
        actions:
          - continue_stage
          - revise_task
    - state_id: dev_entry
      role: stage
      stage_template: development

states:
  - id: architect
    type: agent
    profile: coder
    prompt: prompts/coder.md
    inputs: []
    outputs:
      - id: plan
        type: json
        schema: schemas/plan.schema.json
    timeout_seconds: 60
    max_attempts: 1
    transitions:
      - outcome: completed
        to: dev_entry
  - id: dev_entry
    type: agent
    profile: coder
    prompt: prompts/coder.md
    inputs: []
    outputs: []
    timeout_seconds: 60
    max_attempts: 1
    transitions:
      - outcome: completed
        to: architect
  - id: done
    type: terminal
    result: success
`;

interface Environment {
  root: string;
  bundle: string;
  runRoot: string;
  stateRoot: string;
  pipeline: ResolvedPipelineV2;
}

interface MainFixture extends Environment {
  shortHistory: PipelineV2RunState;
  pendingReplan: PipelineV2RunState;
  open: PipelineV2RunState;
  finalStage: PipelineV2RunState;
  plan1: PreparedPipelineV2RunPlanRevision;
  plan2: PreparedPipelineV2RunPlanRevision;
  plan3: PreparedPipelineV2RunPlanRevision;
  taskA1: PreparedPipelineV2RunTaskRevision;
  taskB1: PreparedPipelineV2RunTaskRevision;
  taskC1: PreparedPipelineV2RunTaskRevision;
  taskA2: PreparedPipelineV2RunTaskRevision;
}

interface SamePlanFixture {
  root: string;
  runRoot: string;
  stateRoot: string;
  pipeline: ResolvedPipelineV2;
  state: PipelineV2RunState;
  plan1: PreparedPipelineV2RunPlanRevision;
  taskA1: PreparedPipelineV2RunTaskRevision;
  taskB1: PreparedPipelineV2RunTaskRevision;
}

const mainFixtures: MainFixture[] = [];
const samePlanFixtures: SamePlanFixture[] = [];
const tempRoots: string[] = [];

let clock = 0;
function nextTick(): Date {
  clock += 1;
  return new Date(Date.UTC(2026, 0, 2, 0, 0, clock));
}

let sessionCounter = 0;
function agentPhases(): PipelineV2RunCommand[] {
  sessionCounter += 1;
  const index = sessionCounter;
  return [
    { kind: "agent_data_prepared" },
    { kind: "agent_execution_session_created", sessionId: `sess-${index}` },
    { kind: "agent_tool_session_created", sessionId: `tool-${index}` },
    { kind: "agent_running" },
    { kind: "agent_outputs_accepted", outputs: [], workerLog: { status: "unavailable" } },
    { kind: "agent_cleanup_completed" },
  ];
}

class RecordingSink {
  readonly commands: string[] = [];

  constructor(private readonly inner: PipelineV2RunStateSink) {}

  get snapshot(): PipelineV2RunState | null {
    return this.inner.snapshot;
  }

  get poisoned(): boolean {
    return this.inner.poisoned;
  }

  async dispatch(command: PipelineV2RunCommand): Promise<void> {
    this.commands.push(command.kind);
    await this.inner.dispatch(command);
  }
}

function snapshotOf(recording: RecordingSink): PipelineV2RunState {
  const state = recording.snapshot;
  if (state === null) {
    throw new Error("fixture setup produced no durable state snapshot");
  }
  return state;
}

function validatedFixtureState(state: PipelineV2RunState, name: string): PipelineV2RunState {
  const validated = validatePipelineV2RunState(state);
  expect(validated.run_id, `${name} run id`).toBe(RUN_ID);
  return validated;
}

async function makeEnvironment(prefix: string): Promise<Environment> {
  const root = await mkdtemp(join(tmpdir(), prefix));
  tempRoots.push(root);
  const bundle = join(root, "bundle");
  await mkdir(join(bundle, "prompts"), { recursive: true });
  await mkdir(join(bundle, "schemas"), { recursive: true });
  await writeFile(join(bundle, "pipeline.yaml"), HISTORICAL_PIPELINE);
  await writeFile(join(bundle, "prompts", "coder.md"), "IMPLEMENT-THE-TASK\n");
  await writeFile(join(bundle, "schemas", "plan.schema.json"), JSON.stringify({ type: "object" }));
  const runRoot = join(root, "runs", RUN_ID);
  await mkdir(runRoot, { recursive: true });
  const stateRoot = join(root, "state");
  await mkdir(stateRoot, { recursive: true });
  const pipeline = await loadPipelineV2(bundle);
  return { root, bundle, runRoot, stateRoot, pipeline };
}

function preparedTask(
  taskId: string,
  revision: number,
  previousSha256: string | null,
  origin: "planning_proposal" | "user_response",
  body: string,
): PreparedPipelineV2RunTaskRevision {
  return prepareTaskRevisionManifest({
    schema_version: 1,
    kind: "task_revision",
    run_id: RUN_ID,
    task_id: taskId,
    revision,
    previous_sha256: previousSha256,
    origin,
    body,
  });
}

function stageSpec(
  id: string,
  tasks: ReadonlyArray<{ task: PreparedPipelineV2RunTaskRevision; id: string }>,
): {
  id: string;
  template: string;
  tasks: { id: string; revision: number; sha256: string; depends_on: readonly string[] }[];
} {
  return {
    id,
    template: "development",
    tasks: tasks.map(({ task, id: taskId }) => ({
      id: taskId,
      revision: task.manifest.revision,
      sha256: task.sha256,
      depends_on: [],
    })),
  };
}

function preparedPlan(
  revision: number,
  previousSha256: string | null,
  originExecution: number,
  stages: ReturnType<typeof stageSpec>[],
): PreparedPipelineV2RunPlanRevision {
  return preparePlanRevisionManifest({
    schema_version: 1,
    kind: "plan_revision",
    run_id: RUN_ID,
    revision,
    previous_sha256: previousSha256,
    root_task: { input_id: "task", sha256: PROTECTED_DIGEST },
    origin_execution: originExecution,
    stages,
  });
}

async function startPlanning(recording: RecordingSink): Promise<void> {
  await recording.dispatch({
    kind: "start_agent_execution",
    stateId: "architect",
    profile: "coder",
    executionRole: "planning",
  });
  for (const command of agentPhases()) {
    await recording.dispatch(command);
  }
}

async function startStage(recording: RecordingSink): Promise<void> {
  await recording.dispatch({
    kind: "start_agent_execution",
    stateId: "dev_entry",
    profile: "coder",
    executionRole: "stage",
    iterationIndex: 1,
  });
  for (const command of agentPhases()) {
    await recording.dispatch(command);
  }
}

async function buildMainFixture(): Promise<MainFixture> {
  const env = await makeEnvironment("p3a-hist-main-");
  const taskA1 = preparedTask("task-a", 1, null, "planning_proposal", "A one");
  const taskB1 = preparedTask("task-b", 1, null, "planning_proposal", "B one");
  const taskC1 = preparedTask("task-c", 1, null, "planning_proposal", "C one");
  const taskA2 = preparedTask("task-a", 2, taskA1.sha256, "user_response", "A two");
  const plan1 = preparedPlan(1, null, 1, [
    stageSpec("stage-1", [{ task: taskA1, id: "task-a" }]),
    stageSpec("stage-gamma", [{ task: taskB1, id: "task-b" }]),
  ]);
  const plan2 = preparedPlan(2, plan1.sha256, 3, [
    stageSpec("stage-1", [{ task: taskA1, id: "task-a" }]),
    stageSpec("stage-gamma", [{ task: taskB1, id: "task-b" }]),
    stageSpec("stage-2", [{ task: taskC1, id: "task-c" }]),
  ]);
  const plan3 = preparedPlan(3, plan2.sha256, 5, [
    stageSpec("stage-1", [{ task: taskA2, id: "task-a" }]),
    stageSpec("stage-gamma", [{ task: taskB1, id: "task-b" }]),
    stageSpec("stage-2", [{ task: taskC1, id: "task-c" }]),
  ]);
  for (const task of [taskA1, taskB1, taskC1, taskA2]) {
    await publishPipelineV2TaskRevision(env.runRoot, task.manifest);
  }
  for (const plan of [plan1, plan2, plan3]) {
    await publishPipelineV2PlanRevision(env.runRoot, plan.manifest);
  }
  const sink = new PipelineV2RunStateSink({ stateRoot: env.stateRoot, runId: RUN_ID, now: nextTick });
  const recording = new RecordingSink(sink);
  const inputs: readonly PipelineV2RunInputState[] = [
    { id: "task", type: "file", protected: true, digest: PROTECTED_DIGEST },
  ];
  await recording.dispatch({
    kind: "create_run",
    runId: RUN_ID,
    pipeline: pipelineV2RunPipelineIdentity(env.pipeline),
    inputs: inputs.map((entry) => ({ ...entry })),
    projectProvenance: V2_PROJECT_PROVENANCE_BINDING,
    profileEpoch: V2_PROFILE_EPOCH_BINDING,
  });
  await startPlanning(recording);
  await recording.dispatch({ kind: "task_revision_accepted", taskId: "task-a", revision: 1, taskSha256: taskA1.sha256 });
  await recording.dispatch({ kind: "task_revision_accepted", taskId: "task-b", revision: 1, taskSha256: taskB1.sha256 });
  await recording.dispatch({ kind: "plan_revision_accepted", planRevision: 1, planSha256: plan1.sha256, originExecution: 1 });
  await recording.dispatch({
    kind: "stage_generation_opened",
    stageId: "stage-1",
    stagePosition: 1,
    templateId: "development",
    planSha256: plan1.sha256,
    initialBudget: 2,
    transitionCount: 0,
  });
  await recording.dispatch({ kind: "stage_iteration_opened", generationIndex: 1, iterationIndex: 1, transitionCount: 0 });
  await recording.dispatch({
    kind: "transition_committed",
    step: { from: "architect", outcome: "completed", to: "dev_entry", transition_index: 0 },
    executionIndex: 1,
  });
  await startStage(recording);
  await recording.dispatch({
    kind: "transition_committed",
    step: { from: "dev_entry", outcome: "completed", to: "architect", transition_index: 0 },
    executionIndex: 2,
  });
  await recording.dispatch({ kind: "stage_iteration_closed", generationIndex: 1, iterationIndex: 1, by: "normal_close" });
  await recording.dispatch({ kind: "stage_generation_closed", generationIndex: 1, by: "next_stage" });
  await startPlanning(recording);
  await recording.dispatch({ kind: "task_revision_accepted", taskId: "task-c", revision: 1, taskSha256: taskC1.sha256 });
  await recording.dispatch({ kind: "plan_revision_accepted", planRevision: 2, planSha256: plan2.sha256, originExecution: 3 });
  await recording.dispatch({
    kind: "stage_generation_opened",
    stageId: "stage-1",
    stagePosition: 1,
    templateId: "development",
    planSha256: plan2.sha256,
    initialBudget: 2,
    transitionCount: 2,
  });
  await recording.dispatch({ kind: "stage_iteration_opened", generationIndex: 2, iterationIndex: 1, transitionCount: 2 });
  await recording.dispatch({
    kind: "transition_committed",
    step: { from: "architect", outcome: "completed", to: "dev_entry", transition_index: 0 },
    executionIndex: 3,
  });
  await startStage(recording);
  await recording.dispatch({
    kind: "transition_committed",
    step: { from: "dev_entry", outcome: "completed", to: "architect", transition_index: 0 },
    executionIndex: 4,
  });
  const shortHistory = validatedFixtureState(snapshotOf(recording), "short-history snapshot");
  await recording.dispatch({
    kind: "run_waiting",
    stateId: "architect",
    reason: "stage_iteration_completed",
    requestSha256: "b".repeat(64),
    actions: [
      { id: "continue_stage", to: "dev_entry" },
      { id: "revise_task", to: "architect" },
    ],
  });
  await recording.dispatch({ kind: "plan_intent_accepted", waitIndex: 1, intentSha256: "c".repeat(64) });
  await recording.dispatch({
    kind: "task_revision_accepted",
    taskId: "task-a",
    revision: 2,
    taskSha256: taskA2.sha256,
    waitIndex: 1,
    intentSha256: "c".repeat(64),
  });
  await recording.dispatch({
    kind: "stage_iteration_closed",
    generationIndex: 2,
    iterationIndex: 1,
    by: "replanned",
    waitIndex: 1,
  });
  await recording.dispatch({
    kind: "wait_response_recorded",
    waitIndex: 1,
    expectedRequestSha256: "b".repeat(64),
    actionId: "revise_task",
    responseSha256: "f".repeat(64),
  });
  await startPlanning(recording);
  await recording.dispatch({ kind: "plan_revision_accepted", planRevision: 3, planSha256: plan3.sha256, originExecution: 5 });
  const pendingReplan = validatedFixtureState(snapshotOf(recording), "pending-replan snapshot");
  await recording.dispatch({ kind: "stage_generation_closed", generationIndex: 2, by: "replanned" });
  await recording.dispatch({
    kind: "stage_generation_opened",
    stageId: "stage-1",
    stagePosition: 1,
    templateId: "development",
    planSha256: plan3.sha256,
    initialBudget: 2,
    transitionCount: 4,
  });
  await recording.dispatch({ kind: "stage_iteration_opened", generationIndex: 3, iterationIndex: 1, transitionCount: 4 });
  const open = validatedFixtureState(snapshotOf(recording), "open snapshot");
  await recording.dispatch({ kind: "stage_iteration_closed", generationIndex: 3, iterationIndex: 1, by: "normal_close" });
  await recording.dispatch({ kind: "stage_generation_closed", generationIndex: 3, by: "final_stage" });
  const finalStage = validatedFixtureState(snapshotOf(recording), "final-stage snapshot");
  return {
    ...env,
    shortHistory,
    pendingReplan,
    open,
    finalStage,
    plan1,
    plan2,
    plan3,
    taskA1,
    taskB1,
    taskC1,
    taskA2,
  };
}

async function buildSamePlanFixture(): Promise<SamePlanFixture> {
  const env = await makeEnvironment("p3a-hist-same-plan-");
  const taskA1 = preparedTask("task-a", 1, null, "planning_proposal", "A one");
  const taskB1 = preparedTask("task-b", 1, null, "planning_proposal", "B one");
  const plan1 = preparedPlan(1, null, 1, [
    stageSpec("stage-1", [{ task: taskA1, id: "task-a" }]),
    stageSpec("stage-gamma", [{ task: taskB1, id: "task-b" }]),
  ]);
  await publishPipelineV2TaskRevision(env.runRoot, taskA1.manifest);
  await publishPipelineV2TaskRevision(env.runRoot, taskB1.manifest);
  await publishPipelineV2PlanRevision(env.runRoot, plan1.manifest);
  const sink = new PipelineV2RunStateSink({ stateRoot: env.stateRoot, runId: RUN_ID, now: nextTick });
  const recording = new RecordingSink(sink);
  await recording.dispatch({
    kind: "create_run",
    runId: RUN_ID,
    pipeline: pipelineV2RunPipelineIdentity(env.pipeline),
    inputs: [{ id: "task", type: "file", protected: true, digest: PROTECTED_DIGEST }],
    projectProvenance: V2_PROJECT_PROVENANCE_BINDING,
    profileEpoch: V2_PROFILE_EPOCH_BINDING,
  });
  await startPlanning(recording);
  await recording.dispatch({ kind: "task_revision_accepted", taskId: "task-a", revision: 1, taskSha256: taskA1.sha256 });
  await recording.dispatch({ kind: "task_revision_accepted", taskId: "task-b", revision: 1, taskSha256: taskB1.sha256 });
  await recording.dispatch({ kind: "plan_revision_accepted", planRevision: 1, planSha256: plan1.sha256, originExecution: 1 });
  await recording.dispatch({
    kind: "stage_generation_opened",
    stageId: "stage-1",
    stagePosition: 1,
    templateId: "development",
    planSha256: plan1.sha256,
    initialBudget: 2,
    transitionCount: 0,
  });
  await recording.dispatch({ kind: "stage_iteration_opened", generationIndex: 1, iterationIndex: 1, transitionCount: 0 });
  await recording.dispatch({
    kind: "transition_committed",
    step: { from: "architect", outcome: "completed", to: "dev_entry", transition_index: 0 },
    executionIndex: 1,
  });
  await startStage(recording);
  await recording.dispatch({
    kind: "transition_committed",
    step: { from: "dev_entry", outcome: "completed", to: "architect", transition_index: 0 },
    executionIndex: 2,
  });
  await recording.dispatch({ kind: "stage_iteration_closed", generationIndex: 1, iterationIndex: 1, by: "normal_close" });
  await recording.dispatch({ kind: "stage_generation_closed", generationIndex: 1, by: "next_stage" });
  await recording.dispatch({
    kind: "stage_generation_opened",
    stageId: "stage-gamma",
    stagePosition: 2,
    templateId: "development",
    planSha256: plan1.sha256,
    initialBudget: 2,
    transitionCount: 2,
  });
  await recording.dispatch({ kind: "stage_iteration_opened", generationIndex: 2, iterationIndex: 1, transitionCount: 2 });
  const state = validatedFixtureState(snapshotOf(recording), "same-plan snapshot");
  return { ...env, state, plan1, taskA1, taskB1 };
}


// --- ORIGINAL P2.6.1 REV61 / REV72 FIXTURES (production construction) --------

interface OriginalRev61Fixture {
  root: string;
  runRoot: string;
  stateRoot: string;
  pipeline: ResolvedPipelineV2;
  state: PipelineV2RunState;
  plan1: PreparedPipelineV2RunPlanRevision;
  plan2: PreparedPipelineV2RunPlanRevision;
}

interface OriginalRev72Fixture {
  root: string;
  runRoot: string;
  stateRoot: string;
  pipeline: ResolvedPipelineV2;
  pendingReplan: PipelineV2RunState;
  state: PipelineV2RunState;
  plan1: PreparedPipelineV2RunPlanRevision;
}

const ORIG61_RUN_ID = "p2-plan-aware-probe";
const ORIG72_RUN_ID = "inspect-run";

const ORIG61_PIPELINE_BASE = `schema_version: 2
entry_state: plan
max_transitions: 64

inputs:
  - id: task
    type: file
    protected: true

outputs:
  - id: result
    required: true
    source:
      state_output:
        state: implement
        output: result

orchestration:
  stage_templates:
    - id: development
      entry_state: implement
  execution_roles:
    - state_id: plan
      role: planning
      plan_output: plan
      stage_wait:
        reason: stage_iteration_completed
        actions:
          - continue_stage
          - revise_task
    - state_id: implement
      role: stage
      stage_template: development
    - state_id: stage_close
      role: stage
      stage_template: development

states:
  - id: plan
    type: agent
    profile: architect
    prompt: prompts/plan.md
    inputs: []
    outputs:
      - id: plan
        type: json
        schema: schemas/plan.schema.json
    timeout_seconds: 60
    max_attempts: 1
    transitions:
      - outcome: completed
        to: implement

  - id: implement
    type: agent
    profile: coder
    prompt: prompts/implement.md
    inputs:
      - id: task
        source:
          stage_task: {}
    outputs:
      - id: result
        type: json
        schema: schemas/agent-result.schema.json
    timeout_seconds: 60
    max_attempts: 1
    transitions:
      - outcome: completed
        to: stage_close

  - id: stage_close
    type: decision
    model: decisions/stage-close.yaml
    inputs:
      - id: result
        source:
          state_output:
            state: implement
            output: result
    transitions:
      - outcome: close_stage
        to: done
      - outcome: hold
        to: failed
      - outcome: uncovered
        to: failed
      - outcome: inconsistent_facts
        to: failed
      - outcome: invalid_facts
        to: failed

  - id: done
    type: terminal
    result: success

  - id: failed
    type: terminal
    result: failed
`;

const ORIG61_PIPELINE = ORIG61_PIPELINE_BASE
  .replace("      - outcome: hold\n        to: failed", "      - outcome: hold\n        to: relay")
  .replace(
    "    - state_id: stage_close",
    "    - state_id: relay\n      role: stage\n      stage_template: development\n    - state_id: stage_close",
  )
  .replace(
    "  - id: stage_close\n    type: decision",
    `  - id: relay
    type: agent
    profile: coder
    prompt: prompts/implement.md
    inputs: []
    outputs:
      - id: result
        type: json
        schema: schemas/agent-result.schema.json
    timeout_seconds: 60
    max_attempts: 1
    transitions:
      - outcome: completed
        to: plan

  - id: stage_close
    type: decision`,
  );

const ORIG61_ROOT_TASK = `# Multi-stage execution preflight P1 — protected root task

Develop from scratch a web application for booking rehearsal rooms.

The application must be delivered through three sequential development stages:

1. Application foundation and data model.
2. Hall availability calendar.
3. Booking implementation.

Each stage is reviewed separately and shares one run-owned project workspace.
`;

const ORIG61_TASK_BODIES: Record<string, string> = {
  "task-alpha": "P2 TASK-ALPHA\nFoundation work for stage-alpha.\n",
  "task-beta": "P2 TASK-BETA\nSuccessor work for stage-beta.\n",
  "task-gamma": "P2 TASK-GAMMA\nFinal work for stage-gamma.\n",
};
const ORIG61_ORDER = ["stage-alpha", "stage-beta", "stage-gamma"] as const;
const ORIG61_STAGE_TASK: Record<string, string> = {
  "stage-alpha": "task-alpha",
  "stage-beta": "task-beta",
  "stage-gamma": "task-gamma",
};

const ORIG72_PIPELINE = `schema_version: 2
entry_state: architect
max_transitions: 40

inputs:
  - id: task
    type: file
    protected: true

outputs: []

orchestration:
  stage_templates:
    - id: development
      entry_state: dev_entry
  execution_roles:
    - state_id: architect
      role: planning
      plan_output: plan
      stage_wait:
        reason: stage_iteration_completed
        actions:
          - continue_stage
          - revise_task
    - state_id: planner2
      role: planning
      plan_output: plan2
      stage_wait:
        reason: stage_iteration_completed
        actions:
          - continue_stage
          - revise_task
    - state_id: dev_entry
      role: stage
      stage_template: development
states:
  - id: architect
    type: agent
    profile: architect
    prompt: prompts/architect.md
    inputs: []
    outputs:
      - id: plan
        type: json
        schema: schemas/plan.schema.json
    timeout_seconds: 60
    max_attempts: 1
    transitions:
      - outcome: completed
        to: dev_entry
  - id: dev_entry
    type: agent
    profile: coder
    prompt: prompts/coder.md
    inputs: []
    outputs: []
    timeout_seconds: 60
    max_attempts: 1
    transitions:
      - outcome: completed
        to: planner2
  - id: planner2
    type: agent
    profile: architect
    prompt: prompts/architect.md
    inputs: []
    outputs:
      - id: plan2
        type: json
        schema: schemas/plan2.schema.json
    timeout_seconds: 60
    max_attempts: 1
    transitions:
      - outcome: completed
        to: dev_entry
  - id: done
    type: terminal
    result: success
`;

const ORIG72_PROPOSAL_R1 = {
  schema_version: 1,
  kind: "run_plan_proposal",
  stages: [{ id: "stage-1", template: "development", tasks: [{ id: "task-a", depends_on: [] }] }],
  new_tasks: [{ id: "task-a", body: "Body A" }],
};
const ORIG72_PROPOSAL_POINTER = {
  schema_version: 1,
  kind: "run_plan_proposal",
  stages: [{ id: "stage-1", template: "development", tasks: [{ id: "task-a", depends_on: [] }] }],
  new_tasks: [],
};
const ORIG_NEUTRAL_CONTROL: PipelineV2CoordinatorControl = {
  currentSignal: () => null,
  freezeSignal: () => null,
};

function origStateStep(
  pipeline: ResolvedPipelineV2,
  stateId: string,
  outcome: string,
): { from: string; outcome: string; to: string; transition_index: number } {
  const state = pipeline.states.find((entry) => entry.id === stateId);
  if (state === undefined || state.type === "terminal") {
    throw new Error(`original fixture has no transition from ${stateId}`);
  }
  const index = state.transitions.findIndex((entry) => entry.outcome === outcome);
  const transition = state.transitions[index];
  if (transition === undefined) {
    throw new Error(`original fixture has no ${outcome} transition from ${stateId}`);
  }
  return { from: stateId, outcome, to: transition.to, transition_index: index };
}

function orig72FakeRuntime(idOffset: number): PipelineV2AgentRuntime {
  let counter = 0;
  const makeSession = () => ({
    sessionId: `fake-${idOffset + (counter += 1)}`,
    runAgent: async () => ({ status: "completed" as const }),
    cleanup: async () => undefined,
  });
  return {
    createExecutionSession: async () => makeSession(),
    createToolSession: async () => makeSession(),
    cleanupSessionsByIds: async () => ({ execution: "completed" as const, tool: "completed" as const }),
  } as unknown as PipelineV2AgentRuntime;
}

async function buildOriginalRev61Fixture(): Promise<OriginalRev61Fixture> {
  const root = await mkdtemp(join(tmpdir(), "p3a-original-rev61-"));
  tempRoots.push(root);
  const bundle = join(root, "bundle");
  await mkdir(join(bundle, "prompts"), { recursive: true });
  await mkdir(join(bundle, "schemas"), { recursive: true });
  await mkdir(join(bundle, "decisions"), { recursive: true });
  await writeFile(join(bundle, "pipeline.yaml"), ORIG61_PIPELINE);
  await writeFile(join(bundle, "prompts", "plan.md"), "PLAN synthetic three-stage work\n");
  await writeFile(join(bundle, "prompts", "implement.md"), "IMPLEMENT exact stage task\n");
  await writeFile(
    join(bundle, "decisions", "stage-close.yaml"),
    "schema_version: 1\nfacts:\n  - id: ready\ndecisions:\n  - id: close_stage\n  - id: hold\nrelations: []\nconstraints: []\nrules:\n  - id: close\n    when:\n      fact: ready\n      equals: true\n    decision: close_stage\n  - id: hold\n    when:\n      fact: ready\n      equals: false\n    decision: hold\n",
  );
  await writeFile(join(bundle, "schemas", "plan.schema.json"), "{\"type\":\"object\"}\n");
  await writeFile(
    join(bundle, "schemas", "agent-result.schema.json"),
    "{\n  \"$schema\": \"https://json-schema.org/draft/2020-12/schema\",\n  \"type\": \"object\",\n  \"additionalProperties\": false,\n  \"required\": [\"ready\"],\n  \"properties\": {\n    \"ready\": { \"type\": \"boolean\" }\n  }\n}\n",
  );
  const stateRoot = join(root, "state");
  await mkdir(join(stateRoot, "pipeline-runs"), { recursive: true, mode: 0o700 });
  const runRoot = join(stateRoot, "pipeline-runs", ORIG61_RUN_ID);
  await mkdir(runRoot, { mode: 0o700 });
  const taskPath = join(root, "root-task.md");
  await writeFile(taskPath, ORIG61_ROOT_TASK, { mode: 0o600 });
  const projectSource = join(root, "project-source");
  await mkdir(projectSource, { recursive: true });
  await writeFile(join(projectSource, "seed.txt"), "P2-PROJECT-SEED\n", { mode: 0o600 });
  const pipeline = await loadPipelineV2(bundle);
  const preparedProject = await prepareRunProject(projectSource, runRoot);
  const runInputs = await snapshotRunInputs(pipeline, [{ id: "task", path: taskPath }], runRoot);
  const sink = new PipelineV2RunStateSink({ stateRoot, runId: ORIG61_RUN_ID, now: nextTick });
  const recording = new RecordingSink(sink);
  const accepted: AcceptedStateOutput[] = [];
  let origSessions = 0;
  const nextOrigSession = (): string => {
    origSessions += 1;
    return `p2-${origSessions}`;
  };
  const writePort = async (activation: Awaited<ReturnType<typeof prepareActivationData>>, portId: string, text: string) => {
    const port = activation.output_ports.find((entry) => entry.id === portId);
    if (port === undefined) {
      throw new Error(`orig61 activation has no output port ${portId}`);
    }
    await writeFile(port.path, text, { mode: 0o600 });
  };
  const runAgent = async (options: {
    stateId: string;
    role: "planning" | "stage";
    iterationIndex?: number;
    stageTask?: Awaited<ReturnType<typeof resolvePipelineV2StageTaskContext>>;
    outputId: string;
    outputText: string;
    commitTransition: boolean;
  }): Promise<number> => {
    const state = snapshotOf(recording);
    const index = state.executions.length + 1;
    const activation = await prepareActivationData(
      pipeline,
      runInputs,
      accepted,
      options.stateId,
      index,
      options.stageTask,
    );
    await writePort(activation, options.outputId, options.outputText);
    const records = await acceptActivationOutputs(pipeline, activation);
    const stateDefinition = pipeline.states.find((entry) => entry.id === options.stateId);
    const stateProfile =
      stateDefinition !== undefined && stateDefinition.type === "agent"
        ? stateDefinition.profile
        : "coder";
    await recording.dispatch({
      kind: "start_agent_execution",
      stateId: options.stateId,
      profile: stateProfile,
      executionRole: options.role,
      ...(options.iterationIndex !== undefined ? { iterationIndex: options.iterationIndex } : {}),
    });
    await recording.dispatch({
      kind: "agent_data_prepared",
      ...(options.stageTask !== undefined
        ? {
            stageTask: {
              taskId: options.stageTask.task_id,
              taskRevision: options.stageTask.task_revision,
              taskManifestSha256: options.stageTask.task_manifest_sha256,
              bodySha256: options.stageTask.body_sha256,
            },
          }
        : {}),
    });
    await recording.dispatch({ kind: "agent_execution_session_created", sessionId: nextOrigSession() });
    await recording.dispatch({ kind: "agent_tool_session_created", sessionId: nextOrigSession() });
    await recording.dispatch({ kind: "agent_running" });
    await recording.dispatch({
      kind: "agent_outputs_accepted",
      outputs: records.map((record) => ({ id: record.output, digest: record.digest })),
      workerLog: { status: "unavailable" },
    });
    await recording.dispatch({ kind: "agent_cleanup_completed" });
    if (options.commitTransition) {
      await recording.dispatch({
        kind: "transition_committed",
        step: origStateStep(pipeline, options.stateId, "completed"),
        executionIndex: index,
      });
    }
    accepted.push(...records);
    return index;
  };
  const runDecision = async (): Promise<void> => {
    const state = snapshotOf(recording);
    const index = state.executions.length + 1;
    const prepared = await prepareDecisionStateData(pipeline, runInputs, accepted, "stage_close", index);
    await recording.dispatch({
      kind: "start_decision_execution",
      stateId: "stage_close",
      inputDigest: prepared.input_digest,
      ...startRoleArgs(pipeline, "stage_close", state),
    });
    const evaluated = evaluatePreparedDecisionState(pipeline, prepared);
    if (evaluated.status !== "selected") {
      throw new Error("orig61 stage decision did not select an outcome");
    }
    await recording.dispatch({
      kind: "decision_evaluated",
      result: {
        status: "selected",
        outcome: evaluated.outcome,
        decision: evaluated.decision,
        rule_id: evaluated.rule_id,
        active_constraint_ids: [...evaluated.active_constraint_ids],
      },
    });
  };
  await recording.dispatch({
    kind: "create_run",
    runId: ORIG61_RUN_ID,
    pipeline: pipelineV2RunPipelineIdentity(pipeline),
    inputs: runInputs.inputs.map((entry) => ({
      id: entry.id,
      type: entry.type,
      protected: entry.protected,
      digest: entry.digest,
    })),
    projectProvenance: preparedProject.binding,
    profileEpoch: { digest: "d".repeat(64), profile_count: 1 },
  });
  const proposal1 = {
    schema_version: 1,
    kind: "run_plan_proposal",
    stages: ORIG61_ORDER.map((stageId) => ({
      id: stageId,
      template: "development",
      tasks: [{ id: ORIG61_STAGE_TASK[stageId]!, depends_on: [] }],
    })),
    new_tasks: ORIG61_ORDER.map((stageId) => ({
      id: ORIG61_STAGE_TASK[stageId]!,
      body: ORIG61_TASK_BODIES[ORIG61_STAGE_TASK[stageId]!]!,
    })),
  };
  await runAgent({
    stateId: "plan",
    role: "planning",
    outputId: "plan",
    outputText: JSON.stringify(proposal1),
    commitTransition: false,
  });
  const taskManifests = ORIG61_ORDER.map((stageId) => {
    const taskId = ORIG61_STAGE_TASK[stageId]!;
    return prepareTaskRevisionManifest({
      schema_version: 1,
      kind: "task_revision",
      run_id: ORIG61_RUN_ID,
      task_id: taskId,
      revision: 1,
      previous_sha256: null,
      origin: "planning_proposal",
      body: ORIG61_TASK_BODIES[taskId]!,
    });
  });
  const rootDigest = runInputs.inputs.find((entry) => entry.id === "task")!.digest;
  const plan1 = preparePlanRevisionManifest({
    schema_version: 1,
    kind: "plan_revision",
    run_id: ORIG61_RUN_ID,
    revision: 1,
    previous_sha256: null,
    root_task: { input_id: "task", sha256: rootDigest },
    origin_execution: 1,
    stages: ORIG61_ORDER.map((stageId, index) => ({
      id: stageId,
      template: "development",
      tasks: [{ id: ORIG61_STAGE_TASK[stageId]!, revision: 1, sha256: taskManifests[index]!.sha256, depends_on: [] }],
    })),
  });
  const candidate1 = preparePipelineV2RunPlanCandidate({
    plan: plan1,
    taskRevisions: taskManifests,
    previousPlan: null,
    previousTaskRevisions: [],
    protectedInputDigest: rootDigest,
  });
  const accepted1 = await acceptPipelineV2RunPlanCandidate({
    pipeline,
    runRoot,
    sink: recording,
    candidate: candidate1,
  });
  await ensurePipelineV2StageIteration({
    compiledPlan: accepted1.compiled_plan,
    stageId: "stage-alpha",
    initialBudget: 1,
    sink: recording,
  });
  await openPipelineV2InitialStageTransition({
    pipeline,
    sink: recording,
    compiledPlan: accepted1.compiled_plan,
    stageId: "stage-alpha",
    initialBudget: 1,
  });
  const stageTask1 = await resolvePipelineV2StageTaskContext({ pipeline, state: snapshotOf(recording), runRoot });
  await runAgent({
    stateId: "implement",
    role: "stage",
    iterationIndex: 1,
    stageTask: stageTask1,
    outputId: "result",
    outputText: JSON.stringify({ ready: false }),
    commitTransition: true,
  });
  await runDecision();
  await recording.dispatch({
    kind: "transition_committed",
    step: origStateStep(pipeline, "stage_close", "hold"),
    executionIndex: snapshotOf(recording).executions.length,
  });
  await runAgent({
    stateId: "relay",
    role: "stage",
    iterationIndex: 1,
    outputId: "result",
    outputText: JSON.stringify({ ready: false }),
    commitTransition: true,
  });
  await enterPipelineV2Wait({
    runRoot,
    sink: recording,
    reason: "stage_iteration_completed",
    actions: [
      { id: "continue_stage", to: "implement" },
      { id: "revise_task", to: "plan" },
    ],
  });
  await applyPipelineV2ReviseTaskIntervention({
    pipeline,
    runRoot,
    sink: recording,
    runId: ORIG61_RUN_ID,
    waitIndex: 1,
    taskId: "task-alpha",
    taskBody: "Revised task-alpha\n",
  });
  const proposal2 = {
    schema_version: 1,
    kind: "run_plan_proposal",
    stages: ORIG61_ORDER.map((stageId) => ({
      id: stageId,
      template: "development",
      tasks: [{ id: ORIG61_STAGE_TASK[stageId]!, depends_on: [] }],
    })),
    new_tasks: [],
  };
  await runAgent({
    stateId: "plan",
    role: "planning",
    outputId: "plan",
    outputText: JSON.stringify(proposal2),
    commitTransition: false,
  });
  const candidate2 = await constructPipelineV2RunPlanCandidateFromProposal({
    runRoot,
    state: snapshotOf(recording),
    proposal: preparePipelineV2RunPlanProposal(proposal2),
  });
  await acceptPipelineV2RunPlanCandidate({ pipeline, runRoot, sink: recording, candidate: candidate2 });
  const plan2Prepared = parsePlanRevisionManifest(await readFile(join(runRoot, "run-plan", "plans", "2.json"), "utf8"));
  const { intent } = (await loadPipelineV2WaitIntent(runRoot, 1))!;
  const restored2 = await restorePipelineV2AcceptedRunPlan({
    pipeline,
    runRoot,
    state: snapshotOf(recording),
  });
  const replannedOptions = {
    pipeline,
    sink: recording,
    compiledPlan: restored2.compiled_plan,
    intent,
    stageId: "stage-alpha",
    initialBudget: 2,
  };
  await openPipelineV2ReplannedStage(replannedOptions);
  await openPipelineV2ReplannedStageTransition(replannedOptions);
  const stageTask2 = await resolvePipelineV2StageTaskContext({ pipeline, state: snapshotOf(recording), runRoot });
  await runAgent({
    stateId: "implement",
    role: "stage",
    iterationIndex: 1,
    stageTask: stageTask2,
    outputId: "result",
    outputText: JSON.stringify({ ready: true }),
    commitTransition: true,
  });
  await runDecision();
  const state = validatePipelineV2RunState(snapshotOf(recording));
  const plan1Prepared = parsePlanRevisionManifest(await readFile(join(runRoot, "run-plan", "plans", "1.json"), "utf8"));
  if (state.revision !== 61) {
    throw new Error(`original rev61 fixture produced revision ${state.revision}, expected 61`);
  }
  return { root, runRoot, stateRoot, pipeline, state, plan1: plan1Prepared, plan2: plan2Prepared };
}

async function buildOriginalRev72Fixture(): Promise<OriginalRev72Fixture> {
  const root = await mkdtemp(join(tmpdir(), "p3a-original-rev72-"));
  tempRoots.push(root);
  const bundle = join(root, "bundle");
  await mkdir(join(bundle, "prompts"), { recursive: true });
  await mkdir(join(bundle, "schemas"), { recursive: true });
  await mkdir(join(bundle, "decisions"), { recursive: true });
  await writeFile(join(bundle, "pipeline.yaml"), ORIG72_PIPELINE);
  await writeFile(join(bundle, "prompts", "coder.md"), "IMPLEMENT-THE-TASK\n");
  await writeFile(join(bundle, "prompts", "architect.md"), "PLAN-THE-WORK\n");
  await writeFile(join(bundle, "schemas", "loose.schema.json"), JSON.stringify({}));
  await writeFile(join(bundle, "schemas", "plan.schema.json"), JSON.stringify({ type: "object" }));
  await writeFile(join(bundle, "schemas", "plan2.schema.json"), JSON.stringify({ type: "object" }));
  await writeFile(join(bundle, "decisions", "model.yaml"), "\nschema_version: 1\n");
  const sources = join(root, "userdata");
  await mkdir(sources, { recursive: true });
  await writeFile(join(sources, "task.md"), "TASK-BODY\n");
  const projectSource = join(root, "project-source");
  await mkdir(projectSource, { recursive: true });
  const stateRoot = join(root, "state");
  await mkdir(join(stateRoot, "pipeline-runs"), { recursive: true, mode: 0o700 });
  const runRoot = join(stateRoot, "pipeline-runs", ORIG72_RUN_ID);
  await mkdir(runRoot, { mode: 0o700 });
  const pipeline = await loadPipelineV2(bundle);
  const preparedProject = await prepareRunProject(projectSource, runRoot);
  const runInputs = await snapshotRunInputs(pipeline, [{ id: "task", path: join(sources, "task.md") }], runRoot);
  let sink = new PipelineV2RunStateSink({ stateRoot, runId: ORIG72_RUN_ID, now: nextTick });
  let recording = new RecordingSink(sink);
  const accepted: AcceptedStateOutput[] = [];
  const activation = async (
    stateId: string,
    options: { commitTransition?: boolean; outputs?: Record<string, string> } = {},
  ): Promise<void> => {
    const state = snapshotOf(recording);
    const index = state.executions.length + 1;
    const prepared = await prepareActivationData(pipeline, runInputs, accepted, stateId, index);
    const stateDefinition = pipeline.states.find((entry) => entry.id === stateId);
    if (stateDefinition === undefined || stateDefinition.type !== "agent") {
      throw new Error(`orig72 state ${stateId} is not an agent state`);
    }
    await recording.dispatch({
      kind: "start_agent_execution",
      stateId,
      profile: stateDefinition.profile,
      ...startRoleArgs(pipeline, stateId, state),
    });
    await recording.dispatch({ kind: "agent_data_prepared" });
    await recording.dispatch({ kind: "agent_execution_session_created", sessionId: `exec-${index}` });
    await recording.dispatch({ kind: "agent_tool_session_created", sessionId: `tool-${index}` });
    await recording.dispatch({ kind: "agent_running" });
    for (const port of prepared.output_ports) {
      await writeFile(port.path, options.outputs?.[port.id] ?? JSON.stringify({ ok: true, port: port.id }));
    }
    const records = await acceptActivationOutputs(pipeline, prepared);
    await recording.dispatch({
      kind: "agent_outputs_accepted",
      outputs: records.map((record) => ({ id: record.output, digest: record.digest })),
      workerLog: { status: "unavailable" },
    });
    await recording.dispatch({ kind: "agent_cleanup_completed" });
    if (options.commitTransition !== false) {
      await recording.dispatch({
        kind: "transition_committed",
        step: origStateStep(pipeline, stateId, "completed"),
        executionIndex: index,
      });
    }
    accepted.push(...records);
  };
  await recording.dispatch({
    kind: "create_run",
    runId: ORIG72_RUN_ID,
    pipeline: pipelineV2RunPipelineIdentity(pipeline),
    inputs: runInputs.inputs.map((entry) => ({
      id: entry.id,
      type: entry.type,
      protected: entry.protected,
      digest: entry.digest,
    })),
    projectProvenance: preparedProject.binding,
    profileEpoch: { digest: "d".repeat(64), profile_count: 1 },
  });
  await activation("architect", { commitTransition: false, outputs: { plan: JSON.stringify(ORIG72_PROPOSAL_R1) } });
  await acceptPipelineV2PlanningRunPlan({ pipeline, runRoot, sink: recording });
  const restored1 = await restorePipelineV2AcceptedRunPlan({ pipeline, runRoot, state: snapshotOf(recording) });
  await ensurePipelineV2StageIteration({
    compiledPlan: restored1.compiled_plan,
    stageId: "stage-1",
    initialBudget: 2,
    sink: recording,
  });
  await recording.dispatch({
    kind: "transition_committed",
    step: compiledTransitionFor(pipeline, "architect", "completed"),
    executionIndex: 1,
  });
  await activation("dev_entry", { commitTransition: false });
  const reopened1 = new RecordingSink(
    await PipelineV2RunStateSink.open({ stateRoot, runId: ORIG72_RUN_ID, now: nextTick }),
  );
  const waiting1 = await resumePipelineV2Run(
    {
      pipeline,
      runId: ORIG72_RUN_ID,
      runRoot,
      sink: reopened1,
      runtime: orig72FakeRuntime(0),
    },
    ORIG_NEUTRAL_CONTROL,
  );
  if (waiting1.ok || !("waiting" in waiting1) || waiting1.waiting !== true) {
    throw new Error("orig72 fixture did not reach wait1");
  }
  recording = reopened1;
  await applyPipelineV2ReviseTaskIntervention({
    pipeline,
    runRoot,
    sink: recording,
    runId: ORIG72_RUN_ID,
    waitIndex: 1,
    taskId: "task-a",
    taskBody: "Body A revised",
  });
  await activation("planner2", {
    commitTransition: false,
    outputs: { plan2: JSON.stringify(ORIG72_PROPOSAL_POINTER) },
  });
  await acceptPipelineV2PlanningRunPlan({ pipeline, runRoot, sink: recording });
  const continued2 = await resumePipelineV2RunAfterPlanningRunPlanHandoff({
    pipeline,
    runRoot,
    sink: recording,
    runtime: orig72FakeRuntime(100),
    control: ORIG_NEUTRAL_CONTROL,
    stageId: "stage-1",
    initialBudget: 2,
  });
  if (continued2.ok || !("waiting" in continued2) || continued2.waiting !== true) {
    throw new Error("orig72 fixture did not reach wait2");
  }
  recording = new RecordingSink(
    await PipelineV2RunStateSink.open({ stateRoot, runId: ORIG72_RUN_ID, now: nextTick }),
  );
  await applyPipelineV2ReviseTaskIntervention({
    pipeline,
    runRoot,
    sink: recording,
    runId: ORIG72_RUN_ID,
    waitIndex: 2,
    taskId: "task-a",
    taskBody: "Body A second revision",
  });
  await activation("planner2", {
    commitTransition: false,
    outputs: { plan2: JSON.stringify(ORIG72_PROPOSAL_POINTER) },
  });
  await acceptPipelineV2PlanningRunPlan({ pipeline, runRoot, sink: recording });
  const pendingReplan = validatePipelineV2RunState(snapshotOf(recording));
  if (pendingReplan.revision !== 59) {
    throw new Error(`original rev72 pending-replan fixture produced revision ${pendingReplan.revision}, expected 59`);
  }
  const continued3 = await resumePipelineV2RunAfterPlanningRunPlanHandoff({
    pipeline,
    runRoot,
    sink: recording,
    runtime: orig72FakeRuntime(200),
    control: ORIG_NEUTRAL_CONTROL,
    stageId: "stage-1",
    initialBudget: 2,
  });
  if (continued3.ok || !("waiting" in continued3) || continued3.waiting !== true) {
    throw new Error("orig72 fixture did not reach wait3");
  }
  const state = validatePipelineV2RunState(snapshotOf(recording));
  if (state.revision !== 72) {
    throw new Error(`original rev72 fixture produced revision ${state.revision}, expected 72`);
  }
  const plan1Prepared = parsePlanRevisionManifest(await readFile(join(runRoot, "run-plan", "plans", "1.json"), "utf8"));
  return { root, runRoot, stateRoot, pipeline, pendingReplan, state, plan1: plan1Prepared };
}

const original61Fixtures: OriginalRev61Fixture[] = [];
const original72Fixtures: OriginalRev72Fixture[] = [];

beforeAll(async () => {
  mainFixtures.push(await buildMainFixture());
  samePlanFixtures.push(await buildSamePlanFixture());
  original61Fixtures.push(await buildOriginalRev61Fixture());
  original72Fixtures.push(await buildOriginalRev72Fixture());
}, 90_000);

afterAll(async () => {
  for (const root of tempRoots) {
    await rm(root, { recursive: true, force: true });
  }
});

function mainFixture(): MainFixture {
  const fixture = mainFixtures[0];
  if (fixture === undefined) {
    throw new Error("main historical fixture was not built");
  }
  return fixture;
}

function samePlanFixture(): SamePlanFixture {
  const fixture = samePlanFixtures[0];
  if (fixture === undefined) {
    throw new Error("same-plan historical fixture was not built");
  }
  return fixture;
}

function original61Fixture(): OriginalRev61Fixture {
  const fixture = original61Fixtures[0];
  if (fixture === undefined) {
    throw new Error("original rev61 fixture was not built");
  }
  return fixture;
}

function original72Fixture(): OriginalRev72Fixture {
  const fixture = original72Fixtures[0];
  if (fixture === undefined) {
    throw new Error("original rev72 fixture was not built");
  }
  return fixture;
}

interface RecordedOps {
  ops: PipelineV2RunPlanRestoreOps;
  calls: string[];
}

function recordingOps(
  delegate: PipelineV2RunPlanRestoreOps = productionRunPlanRestoreOps,
): RecordedOps {
  const calls: string[] = [];
  const ops: PipelineV2RunPlanRestoreOps = {
    loadPlanRevision: async (runRoot, revision) => {
      calls.push(`plan:${revision}`);
      return await delegate.loadPlanRevision(runRoot, revision);
    },
    loadTaskRevision: async (runRoot, taskId, revision) => {
      calls.push(`task:${taskId}:${revision}`);
      return await delegate.loadTaskRevision(runRoot, taskId, revision);
    },
  };
  return { ops, calls };
}

function cloneState(state: PipelineV2RunState): PipelineV2RunState {
  return JSON.parse(JSON.stringify(state)) as PipelineV2RunState;
}

function historicalSelector(generationIndex: number): unknown {
  return { kind: "historical_generation", generationIndex };
}

async function restoreHistoricalDirect(
  fixture: { pipeline: ResolvedPipelineV2; runRoot: string; state: PipelineV2RunState },
  selector: unknown,
  ops: PipelineV2RunPlanRestoreOps,
): Promise<unknown> {
  return await restorePipelineV2AcceptedRunPlanInternal(
    { pipeline: fixture.pipeline, runRoot: fixture.runRoot, state: fixture.state },
    ops,
    selector as never,
  );
}

async function capture<T>(promise: Promise<T>): Promise<
  | { ok: true; value: T }
  | { ok: false; error: unknown }
> {
  try {
    return { ok: true, value: await promise };
  } catch (error) {
    return { ok: false, error };
  }
}

async function copyTree(source: string, destination: string): Promise<void> {
  const info = await lstat(source);
  if (info.isDirectory()) {
    await mkdir(destination, { recursive: true, mode: info.mode & 0o7777 });
    await chmod(destination, info.mode & 0o7777);
    const entries = await readdir(source);
    entries.sort();
    for (const entry of entries) {
      await copyTree(join(source, entry), join(destination, entry));
    }
    return;
  }
  if (info.isSymbolicLink()) {
    await symlink(await readlink(source), destination);
    return;
  }
  if (info.isFile()) {
    const bytes = await readFile(source);
    await writeFile(destination, bytes, { mode: info.mode & 0o7777 });
    await chmod(destination, info.mode & 0o7777);
    return;
  }
  throw new Error("fixture copy encountered an unsupported entry kind");
}

async function copyRunRoot(
  sourceRunRoot: string,
  runId: string = RUN_ID,
): Promise<{ root: string; runRoot: string }> {
  const root = await mkdtemp(join(tmpdir(), "p3a-hist-copy-"));
  tempRoots.push(root);
  const parent = join(root, "runs");
  await mkdir(parent, { recursive: true });
  const runRoot = join(parent, runId);
  await copyTree(sourceRunRoot, runRoot);
  return { root, runRoot };
}

function outcomeSummary(
  outcome: Awaited<ReturnType<typeof capture<unknown>>>,
  calls: readonly string[],
): {
  ok: boolean;
  errorName?: string;
  reason?: unknown;
  state?: string;
  planRevision?: unknown;
  calls: string[];
} {
  if (outcome.ok) {
    const value = outcome.value as { compiled_plan?: { plan_revision?: unknown } } | null;
    return {
      ok: true,
      planRevision: value?.compiled_plan?.plan_revision,
      calls: [...calls],
    };
  }
  const error = outcome.error as {
    constructor?: { name?: string };
    reason?: unknown;
    state?: unknown;
  } | null;
  return {
    ok: false,
    errorName: error?.constructor?.name,
    reason: error?.reason,
    state: Object.prototype.hasOwnProperty.call(error ?? {}, "state")
      ? error?.state === null
        ? "null"
        : "attached"
      : "none",
    calls: [...calls],
  };
}

function selectionSummary(
  result: unknown,
  calls: readonly string[],
): { planRevision: unknown; calls: string[] } {
  const typed = result as { compiled_plan?: { plan_revision?: unknown } } | null;
  return { planRevision: typed?.compiled_plan?.plan_revision, calls: [...calls] };
}

interface LoaderBarrier {
  entered: Promise<void>;
  enter: () => void;
  releasePromise: Promise<void>;
  release: () => void;
}

function createLoaderBarrier(): LoaderBarrier {
  let markEntered: (() => void) | undefined;
  let releaseGate: (() => void) | undefined;
  const entered = new Promise<void>((resolve) => {
    markEntered = resolve;
  });
  const releasePromise = new Promise<void>((resolve) => {
    releaseGate = resolve;
  });
  return {
    entered,
    enter: () => markEntered?.(),
    releasePromise,
    release: () => releaseGate?.(),
  };
}

function originalPlan1Foreign(original: OriginalRev72Fixture): string {
  const manifest = JSON.parse(JSON.stringify(original.plan1.manifest)) as {
    run_id: string;
  };
  manifest.run_id = "different-run";
  return preparePlanRevisionManifest(manifest).canonical_json;
}

function originalPlan1Inconsistent(original: OriginalRev72Fixture): string {
  const manifest = JSON.parse(JSON.stringify(original.plan1.manifest)) as {
    stages: Array<{ id: string }>;
  };
  manifest.stages[0]!.id = "different-stage";
  return preparePlanRevisionManifest(manifest).canonical_json;
}

async function fingerprint(root: string): Promise<string> {
  const lines: string[] = [];
  const walk = async (dir: string, relative: string): Promise<void> => {
    const entries = await readdir(dir, { withFileTypes: true });
    entries.sort((left, right) => (left.name < right.name ? -1 : left.name > right.name ? 1 : 0));
    for (const entry of entries) {
      const childRelative = relative === "" ? entry.name : `${relative}/${entry.name}`;
      const childPath = join(dir, entry.name);
      const info = await lstat(childPath);
      if (info.isSymbolicLink()) {
        lines.push(`${childRelative} symlink ${await readlink(childPath)}`);
      } else if (info.isDirectory()) {
        lines.push(`${childRelative} dir ${(info.mode & 0o7777).toString(8)} ${info.ino}`);
        await walk(childPath, childRelative);
      } else if (info.isFile()) {
        lines.push(
          `${childRelative} file ${(info.mode & 0o7777).toString(8)} ${info.ino} ${(await readFile(childPath)).toString("base64")}`,
        );
      } else {
        lines.push(`${childRelative} other`);
      }
    }
  };
  await walk(root, "");
  return lines.join("\n");
}

async function overwriteArtifact(path: string, canonicalJson: string): Promise<void> {
  await writeFile(path, canonicalJson);
  await chmod(path, 0o600);
}

function alternatePlan1(fixture: MainFixture): PreparedPipelineV2RunPlanRevision {
  return preparedPlan(1, null, 1, [
    stageSpec("stage-gamma", [{ task: fixture.taskB1, id: "task-b" }]),
    stageSpec("stage-1", [{ task: fixture.taskA1, id: "task-a" }]),
  ]);
}

function alternatePlan2(fixture: MainFixture): PreparedPipelineV2RunPlanRevision {
  return preparedPlan(2, fixture.plan1.sha256, 3, [
    stageSpec("stage-1", [{ task: fixture.taskA1, id: "task-a" }]),
    stageSpec("stage-gamma", [{ task: fixture.taskB1, id: "task-b" }]),
  ]);
}

function foreignPlan(): PreparedPipelineV2RunPlanRevision {
  const foreignTask = prepareTaskRevisionManifest({
    schema_version: 1,
    kind: "task_revision",
    run_id: "foreign-run",
    task_id: "task-a",
    revision: 1,
    previous_sha256: null,
    origin: "planning_proposal",
    body: "foreign body",
  });
  return preparePlanRevisionManifest({
    schema_version: 1,
    kind: "plan_revision",
    run_id: "foreign-run",
    revision: 1,
    previous_sha256: null,
    root_task: { input_id: "task", sha256: PROTECTED_DIGEST },
    origin_execution: 1,
    stages: [
      {
        id: "stage-1",
        template: "development",
        tasks: [
          {
            id: "task-a",
            revision: 1,
            sha256: foreignTask.sha256,
            depends_on: [],
          },
        ],
      },
    ],
  });
}

const NEW_MODULE_URL = new URL(
  "../src/pipeline_v2_historical_generation_plan_internal.ts",
  import.meta.url,
).href;

interface NewModule {
  createPipelineV2HistoricalPlanResolver: (
    options: { pipeline: ResolvedPipelineV2; runRoot: string; state: unknown },
    ops?: PipelineV2RunPlanRestoreOps,
  ) => {
    resolveGeneration: (generationIndex: number) => Promise<any>;
  };
  resolvePipelineV2GenerationPlan: (
    options: {
      pipeline: ResolvedPipelineV2;
      runRoot: string;
      state: unknown;
      generationIndex: number;
    },
    ops?: PipelineV2RunPlanRestoreOps,
  ) => Promise<any>;
}

async function loadNewModule(): Promise<NewModule> {
  return (await import(NEW_MODULE_URL)) as NewModule;
}

// --- GREEN FIXTURE / CONTROL TESTS -----------------------------------------

test("[GREEN FIXTURE] main and same-plan snapshots validate and all fixture artifacts exist", async () => {
  const main = mainFixture();
  const same = samePlanFixture();
  expect(main.shortHistory.plan_revisions).toHaveLength(2);
  expect(main.shortHistory.generations.map((generation) => generation.closed?.by ?? "open")).toEqual([
    "next_stage",
    "open",
  ]);
  expect(main.pendingReplan.plan_revisions).toHaveLength(3);
  expect(main.pendingReplan.generations.map((generation) => generation.closed?.by ?? "open")).toEqual([
    "next_stage",
    "open",
  ]);
  expect(main.open.plan_revisions).toHaveLength(3);
  expect(main.open.generations.map((generation) => generation.closed?.by ?? "open")).toEqual([
    "next_stage",
    "replanned",
    "open",
  ]);
  expect(main.finalStage.generations.map((generation) => generation.closed?.by ?? "open")).toEqual([
    "next_stage",
    "replanned",
    "final_stage",
  ]);
  expect(same.state.plan_revisions).toHaveLength(1);
  expect(same.state.generations.map((generation) => generation.closed?.by ?? "open")).toEqual([
    "next_stage",
    "open",
  ]);
  for (const state of [main.shortHistory, main.pendingReplan, main.open, main.finalStage, same.state]) {
    expect(() => validatePipelineV2RunState(state)).not.toThrow();
  }
  for (const path of [
    join(main.runRoot, "run-plan", "plans", "1.json"),
    join(main.runRoot, "run-plan", "plans", "2.json"),
    join(main.runRoot, "run-plan", "plans", "3.json"),
    join(main.runRoot, "run-plan", "tasks", "task-a", "1.json"),
    join(main.runRoot, "run-plan", "tasks", "task-a", "2.json"),
    join(main.runRoot, "run-plan", "tasks", "task-b", "1.json"),
    join(main.runRoot, "run-plan", "tasks", "task-c", "1.json"),
  ]) {
    expect((await lstat(path)).isFile()).toBe(true);
  }
  expect(main.open.cursor.transition_count).toBe(4);
});

test("[GREEN CONTROL] existing restore default/last/previous behavior and load orders are unchanged", async () => {
  const main = mainFixture();
  const state = main.open;
  const lastOrder = [
    "plan:3",
    "plan:2",
    "task:task-a:2",
    "task:task-a:1",
    "task:task-b:1",
    "task:task-c:1",
  ];
  const previousOrder = [
    "plan:2",
    "plan:1",
    "task:task-a:1",
    "task:task-b:1",
    "task:task-c:1",
  ];
  const defaultResult = await restorePipelineV2AcceptedRunPlan({
    pipeline: main.pipeline,
    runRoot: main.runRoot,
    state,
  });
  expect(defaultResult.compiled_plan.plan_revision).toBe(3);

  const lastOps = recordingOps();
  const lastResult = await restorePipelineV2AcceptedRunPlanInternal(
    { pipeline: main.pipeline, runRoot: main.runRoot, state },
    lastOps.ops,
    "last",
  );
  expect(lastResult.compiled_plan.plan_revision).toBe(3);
  expect(lastOps.calls).toEqual(lastOrder);

  const previousOps = recordingOps();
  const previousResult = await restorePipelineV2AcceptedRunPlanInternal(
    { pipeline: main.pipeline, runRoot: main.runRoot, state },
    previousOps.ops,
    "previous",
  );
  expect(previousResult.compiled_plan.plan_revision).toBe(2);
  expect(previousOps.calls).toEqual(previousOrder);
  expect(lastResult.state).toEqual(state);
  expect(Object.isFrozen(lastResult.state)).toBe(true);
});

test("[GREEN CONTROL] pending-replan previous selection resolves plan2 while plan3 is latest", async () => {
  const main = mainFixture();
  const lastOps = recordingOps();
  const last = await restorePipelineV2AcceptedRunPlanInternal(
    { pipeline: main.pipeline, runRoot: main.runRoot, state: main.pendingReplan },
    lastOps.ops,
    "last",
  );
  expect(last.compiled_plan.plan_revision).toBe(3);
  const previousOps = recordingOps();
  const previous = await restorePipelineV2AcceptedRunPlanInternal(
    { pipeline: main.pipeline, runRoot: main.runRoot, state: main.pendingReplan },
    previousOps.ops,
    "previous",
  );
  expect(previous.compiled_plan.plan_revision).toBe(2);
  expect(previousOps.calls).toEqual([
    "plan:2",
    "plan:1",
    "task:task-a:1",
    "task:task-b:1",
    "task:task-c:1",
  ]);
  expect(main.pendingReplan.generations[1]?.plan_sha256).toBe(main.plan2.sha256);
  expect(main.pendingReplan.plan_revisions[2]?.sha256).toBe(main.plan3.sha256);
});

test("[GREEN CONTROL] direct restore keeps identity/run-root validation before historical ledger selection", async () => {
  const main = mainFixture();
  const foreignRoot = join(main.root, "runs", "foreign-run");
  await mkdir(foreignRoot, { recursive: true });
  const rootOps = recordingOps();
  const rootCause = await capture(
    restorePipelineV2AcceptedRunPlanInternal(
      { pipeline: main.pipeline, runRoot: foreignRoot, state: main.open },
      rootOps.ops,
      historicalSelector(1) as never,
    ),
  );
  expect(rootCause.ok).toBe(false);
  if (!rootCause.ok) {
    expect(rootCause.error).toBeInstanceOf(PipelineV2RunPlanRestoreError);
    expect((rootCause.error as PipelineV2RunPlanRestoreError).reason).toBe("pipeline_mismatch");
  }
  expect(rootOps.calls).toEqual([]);

  const identityState = cloneState(main.open);
  (identityState.pipeline as { execution_snapshot_sha256: string }).execution_snapshot_sha256 = "9".repeat(64);
  expect(() => validatePipelineV2RunState(identityState)).not.toThrow();
  const identityOps = recordingOps();
  const identityCause = await capture(
    restorePipelineV2AcceptedRunPlanInternal(
      { pipeline: main.pipeline, runRoot: main.runRoot, state: identityState },
      identityOps.ops,
      historicalSelector(99) as never,
    ),
  );
  expect(identityCause.ok).toBe(false);
  if (!identityCause.ok) {
    expect(identityCause.error).toBeInstanceOf(PipelineV2RunPlanRestoreError);
    expect((identityCause.error as PipelineV2RunPlanRestoreError).reason).toBe("pipeline_mismatch");
  }
  expect(identityOps.calls).toEqual([]);
});

test("[GREEN CONTROL] direct restore separates store conflicts from loaded manifest/ledger mismatches", async () => {
  const main = mainFixture();
  const conflict = await copyRunRoot(main.runRoot);
  const conflictOps = recordingOps();
  await overwriteArtifact(join(conflict.runRoot, "run-plan", "plans", "2.json"), foreignPlan().canonical_json);
  const conflictCause = await capture(
    restorePipelineV2AcceptedRunPlanInternal(
      { pipeline: main.pipeline, runRoot: conflict.runRoot, state: main.open },
      conflictOps.ops,
      "last",
    ),
  );
  expect(conflictCause.ok).toBe(false);
  if (!conflictCause.ok) {
    expect(conflictCause.error).toBeInstanceOf(PipelineV2RunPlanStoreError);
    expect((conflictCause.error as PipelineV2RunPlanStoreError).reason).toBe("conflict");
    expect(conflictCause.error).not.toBeInstanceOf(PipelineV2RunPlanRestoreError);
  }

  const revisionConflict = await copyRunRoot(main.runRoot);
  const revisionOps = recordingOps();
  await overwriteArtifact(
    join(revisionConflict.runRoot, "run-plan", "plans", "2.json"),
    main.plan3.canonical_json,
  );
  const revisionCause = await capture(
    restorePipelineV2AcceptedRunPlanInternal(
      { pipeline: main.pipeline, runRoot: revisionConflict.runRoot, state: main.open },
      revisionOps.ops,
      "last",
    ),
  );
  expect(revisionCause.ok).toBe(false);
  if (!revisionCause.ok) {
    expect(revisionCause.error).toBeInstanceOf(PipelineV2RunPlanStoreError);
    expect((revisionCause.error as PipelineV2RunPlanStoreError).reason).toBe("conflict");
  }

  const taskConflict = await copyRunRoot(main.runRoot);
  const taskOps = recordingOps();
  await overwriteArtifact(
    join(taskConflict.runRoot, "run-plan", "tasks", "task-a", "1.json"),
    main.taskB1.canonical_json,
  );
  const taskCause = await capture(
    restorePipelineV2AcceptedRunPlanInternal(
      { pipeline: main.pipeline, runRoot: taskConflict.runRoot, state: main.open },
      taskOps.ops,
      "previous",
    ),
  );
  expect(taskCause.ok).toBe(false);
  if (!taskCause.ok) {
    expect(taskCause.error).toBeInstanceOf(PipelineV2RunPlanStoreError);
    expect((taskCause.error as PipelineV2RunPlanStoreError).reason).toBe("conflict");
  }

  const mismatch = await copyRunRoot(main.runRoot);
  const mismatchOps = recordingOps();
  await overwriteArtifact(
    join(mismatch.runRoot, "run-plan", "plans", "2.json"),
    alternatePlan2(main).canonical_json,
  );
  const mismatchCause = await capture(
    restorePipelineV2AcceptedRunPlanInternal(
      { pipeline: main.pipeline, runRoot: mismatch.runRoot, state: main.open },
      mismatchOps.ops,
      "last",
    ),
  );
  expect(mismatchCause.ok).toBe(false);
  if (!mismatchCause.ok) {
    expect(mismatchCause.error).toBeInstanceOf(PipelineV2RunPlanRestoreError);
    expect((mismatchCause.error as PipelineV2RunPlanRestoreError).reason).toBe("artifact_mismatch");
    expect(mismatchCause.error).not.toBeInstanceOf(PipelineV2RunPlanStoreError);
  }
});

test("[GREEN CONTROL] existing restore keeps fixture and copied run-tree fingerprints byte-identical", async () => {
  const main = mainFixture();
  const baseBefore = await fingerprint(main.root);
  const copy = await copyRunRoot(main.runRoot);
  const copyBefore = await fingerprint(copy.runRoot);
  await restorePipelineV2AcceptedRunPlan({
    pipeline: main.pipeline,
    runRoot: copy.runRoot,
    state: main.open,
  });
  await restorePipelineV2AcceptedRunPlanInternal(
    { pipeline: main.pipeline, runRoot: copy.runRoot, state: main.open },
    productionRunPlanRestoreOps,
    "previous",
  );
  expect(await fingerprint(copy.runRoot)).toBe(copyBefore);
  expect(await fingerprint(main.root)).toBe(baseBefore);
});

// --- BEHAVIORAL-RED SELECTOR TESTS AGAINST UNCHANGED PRODUCTION -------------

test("[GREEN FIXTURE] original P2.6.1 rev61 fixture pins revision 61, plans, generations and task ledger", async () => {
  const original = original61Fixture();
  const state = original.state;
  expect(state.run_id).toBe(ORIG61_RUN_ID);
  expect(state.revision).toBe(61);
  expect(state.status).toBe("active");
  expect(state.phase).toBe("running");
  expect(state.cursor).toEqual({ current_state: "stage_close", transition_count: 6 });
  expect(state.executions).toHaveLength(7);
  expect(state.transitions).toHaveLength(6);
  expect(state.plan_revisions).toEqual([
    {
      index: 1,
      revision: 1,
      sha256: "33709f0f911bba8cc7197e2b4fe44f148a02fbebd9baf7dc170f02ac623f1695",
      previous_sha256: null,
      origin_execution: 1,
    },
    {
      index: 2,
      revision: 2,
      sha256: "a6d53a4b21e3ccf76fe76755410f0e7eba3aa50b15b797ccd450d7accaa0b5b8",
      previous_sha256: "33709f0f911bba8cc7197e2b4fe44f148a02fbebd9baf7dc170f02ac623f1695",
      origin_execution: 5,
    },
  ]);
  expect(original.plan1.sha256).toBe(state.plan_revisions[0]!.sha256);
  expect(original.plan2.sha256).toBe(state.plan_revisions[1]!.sha256);
  expect(state.task_revisions).toEqual([
    {
      index: 1,
      task_id: "task-alpha",
      revision: 1,
      sha256: "6eb735a24ce046d74b60877826add2f9ceef03ec4ed9c807cc5db627a4fe77e5",
      previous_sha256: null,
    },
    {
      index: 2,
      task_id: "task-beta",
      revision: 1,
      sha256: "f0e93ea77d1c36ce459492fe2f3fbcd3f60efb198535bf522ea763cac814f3b9",
      previous_sha256: null,
    },
    {
      index: 3,
      task_id: "task-gamma",
      revision: 1,
      sha256: "770fcda8a9e888934c4c21209c67ba8afb84f8e901447de730cbba3aed35cd1e",
      previous_sha256: null,
    },
    {
      index: 4,
      task_id: "task-alpha",
      revision: 2,
      sha256: "868aad9bbd28c55ec663ba07afd43c51f5777346b82da92bd4d98355aaff05a6",
      previous_sha256: "6eb735a24ce046d74b60877826add2f9ceef03ec4ed9c807cc5db627a4fe77e5",
      wait_index: 1,
      intent_sha256: "a77152a005227f391798eeb2af955a0e92bbac5ac35c6703f7338cbe66a1e887",
    },
  ]);
  expect(state.generations).toEqual([
    {
      index: 1,
      stage_id: "stage-alpha",
      stage_position: 1,
      template_id: "development",
      plan_sha256: "33709f0f911bba8cc7197e2b4fe44f148a02fbebd9baf7dc170f02ac623f1695",
      initial_budget: 1,
      opened_transition_count: 0,
      iteration_count: 1,
      iterations: [
        {
          index: 1,
          opened_transition_count: 0,
          closed: { by: "replanned", wait_index: 1, closed_transition_count: 4 },
        },
      ],
      closed: { by: "replanned", closed_transition_count: 4 },
    },
    {
      index: 2,
      stage_id: "stage-alpha",
      stage_position: 1,
      template_id: "development",
      plan_sha256: "a6d53a4b21e3ccf76fe76755410f0e7eba3aa50b15b797ccd450d7accaa0b5b8",
      initial_budget: 2,
      opened_transition_count: 4,
      iteration_count: 1,
      iterations: [
        {
          index: 1,
          opened_transition_count: 4,
        },
      ],
      open_iteration: { index: 1, opened_transition_count: 4 },
    },
  ]);
  expect(state.waits).toEqual([
    {
      index: 1,
      transition_count: 4,
      state_id: "plan",
      reason: "stage_iteration_completed",
      request_sha256: "da80492293817c9f50a7b265166de708e21acc33b82a27e34251a269b22600c5",
      actions: [
        { id: "continue_stage", to: "implement" },
        { id: "revise_task", to: "plan" },
      ],
      intent: { intent_sha256: "a77152a005227f391798eeb2af955a0e92bbac5ac35c6703f7338cbe66a1e887" },
      response: {
        action_id: "revise_task",
        response_sha256: "d94987590ada51eb79d8831c372fb6ccfa0df0bc885e357c31b1b7e66b99af3d",
      },
    },
  ]);
  for (const mutation of ["position", "stage_id"] as const) {
    const mutated = cloneState(original.state);
    if (mutation === "position") {
      (mutated.generations[0] as unknown as { stage_position: number }).stage_position = 2;
    } else {
      (mutated.generations[0] as unknown as { stage_id: string }).stage_id = "stage-gamma";
    }
    expect(() => validatePipelineV2RunState(mutated), `${mutation} mutation validates`).not.toThrow();
    expect(mutated.generations[1]).toEqual(original.state.generations[1]);
    expect(mutated.generations[1]?.plan_sha256).toBe(
      "a6d53a4b21e3ccf76fe76755410f0e7eba3aa50b15b797ccd450d7accaa0b5b8",
    );
  }
});

test("[GREEN FIXTURE] original P2.6.1 rev72 two-replan fixture pins revision 72, three plans, three generations and task-a revisions 1/2/3", async () => {
  const original = original72Fixture();
  const state = original.state;
  expect(state.run_id).toBe(ORIG72_RUN_ID);
  expect(state.revision).toBe(72);
  expect(state.status).toBe("waiting");
  expect(state.phase).toBe("waiting");
  expect(state.cursor).toEqual({ current_state: "planner2", transition_count: 6 });
  expect(state.executions).toHaveLength(6);
  expect(state.transitions).toHaveLength(6);
  expect(state.plan_revisions).toEqual([
    {
      index: 1,
      revision: 1,
      sha256: "215b35b43eae51dd5fbc374466d4dabcad3eee8f8705ef4de02b984734a4edf5",
      previous_sha256: null,
      origin_execution: 1,
    },
    {
      index: 2,
      revision: 2,
      sha256: "9d72bbf1ee4c4f9b338da20b60f48ae6ad5fd23d0748334a6001b55a0cca4c4e",
      previous_sha256: "215b35b43eae51dd5fbc374466d4dabcad3eee8f8705ef4de02b984734a4edf5",
      origin_execution: 3,
    },
    {
      index: 3,
      revision: 3,
      sha256: "4333c24d3fa5457dce31688ff006921af4e88a6f886b7f75ba30e31646447334",
      previous_sha256: "9d72bbf1ee4c4f9b338da20b60f48ae6ad5fd23d0748334a6001b55a0cca4c4e",
      origin_execution: 5,
    },
  ]);
  expect(original.plan1.sha256).toBe(state.plan_revisions[0]!.sha256);
  expect(state.task_revisions).toEqual([
    {
      index: 1,
      task_id: "task-a",
      revision: 1,
      sha256: "55aff362f72586c0e5a580e9d589fea2d90cad0c10cd22924954710bf22321a3",
      previous_sha256: null,
    },
    {
      index: 2,
      task_id: "task-a",
      revision: 2,
      sha256: "78220512fa3b4088325f3d34337eeab6286170f9f2b898f38289d14bdf853342",
      previous_sha256: "55aff362f72586c0e5a580e9d589fea2d90cad0c10cd22924954710bf22321a3",
      wait_index: 1,
      intent_sha256: "a249572aabefc001dee8aa975503ec4a5164499e38d98cc48dc52b434eea584e",
    },
    {
      index: 3,
      task_id: "task-a",
      revision: 3,
      sha256: "15f459ffca0f343be99c75e9184e2991e3f7143e4428133a4ec8e38eb935dbcd",
      previous_sha256: "78220512fa3b4088325f3d34337eeab6286170f9f2b898f38289d14bdf853342",
      wait_index: 2,
      intent_sha256: "0c7c589701d1a9d3679e493f2070f8bbeb0b8c2168566e45a4f6767270b330db",
    },
  ]);
  expect(state.generations).toEqual([
    {
      index: 1,
      stage_id: "stage-1",
      stage_position: 1,
      template_id: "development",
      plan_sha256: "215b35b43eae51dd5fbc374466d4dabcad3eee8f8705ef4de02b984734a4edf5",
      initial_budget: 2,
      opened_transition_count: 0,
      iteration_count: 1,
      iterations: [
        {
          index: 1,
          opened_transition_count: 0,
          closed: { by: "replanned", wait_index: 1, closed_transition_count: 2 },
        },
      ],
      closed: { by: "replanned", closed_transition_count: 2 },
    },
    {
      index: 2,
      stage_id: "stage-1",
      stage_position: 1,
      template_id: "development",
      plan_sha256: "9d72bbf1ee4c4f9b338da20b60f48ae6ad5fd23d0748334a6001b55a0cca4c4e",
      initial_budget: 2,
      opened_transition_count: 2,
      iteration_count: 1,
      iterations: [
        {
          index: 1,
          opened_transition_count: 2,
          closed: { by: "replanned", wait_index: 2, closed_transition_count: 4 },
        },
      ],
      closed: { by: "replanned", closed_transition_count: 4 },
    },
    {
      index: 3,
      stage_id: "stage-1",
      stage_position: 1,
      template_id: "development",
      plan_sha256: "4333c24d3fa5457dce31688ff006921af4e88a6f886b7f75ba30e31646447334",
      initial_budget: 2,
      opened_transition_count: 4,
      iteration_count: 1,
      iterations: [{ index: 1, opened_transition_count: 4 }],
      open_iteration: { index: 1, opened_transition_count: 4 },
    },
  ]);
  expect(state.waits).toHaveLength(3);
  expect(state.waits.map((wait) => [wait.index, wait.transition_count, wait.state_id])).toEqual([
    [1, 2, "planner2"],
    [2, 4, "planner2"],
    [3, 6, "planner2"],
  ]);
  expect(state.waits[0]?.intent).toEqual({
    intent_sha256: "a249572aabefc001dee8aa975503ec4a5164499e38d98cc48dc52b434eea584e",
  });
  expect(state.waits[0]?.response).toEqual({
    action_id: "revise_task",
    response_sha256: "f40ba72f5c8f888f24e67194bb3bda9236cc56f0455d21f51566c83ad91fd1f8",
  });
  expect(state.waits[1]?.intent).toEqual({
    intent_sha256: "0c7c589701d1a9d3679e493f2070f8bbeb0b8c2168566e45a4f6767270b330db",
  });
  expect(state.waits[1]?.response).toEqual({
    action_id: "revise_task",
    response_sha256: "e93516cfd98e5b7dcbda1938defbe1e5942bdf19afe9aecb40a112f7cca2d849",
  });
  expect(state.waits[2]?.intent).toBeUndefined();
  expect(state.waits[2]?.response).toBeUndefined();
  expect(state.waits[2]?.actions).toEqual([
    { id: "continue_stage", to: "dev_entry" },
    { id: "revise_task", to: "planner2" },
  ]);
});

test("[GREEN CONTROL] original rev61 legacy previous selection resolves plan1 load order", async () => {
  const original = original61Fixture();
  const ops = recordingOps();
  const result = await restorePipelineV2AcceptedRunPlanInternal(
    { pipeline: original.pipeline, runRoot: original.runRoot, state: original.state },
    ops.ops,
    "previous",
  );
  expect(selectionSummary(result, ops.calls)).toEqual({
    planRevision: 1,
    calls: [
      "plan:1",
      "task:task-alpha:1",
      "task:task-beta:1",
      "task:task-gamma:1",
    ],
  });
});

test("[GREEN BEFORE] existing validateOpenStageGenerationBinding authorizes the original rev72 pending-replan boundary", async () => {
  const original = original72Fixture();
  const pending = original.pendingReplan;
  expect(pending.revision).toBe(59);
  expect(pending.status).toBe("active");
  expect(pending.phase).toBe("running");
  expect(pending.cursor).toEqual({ current_state: "planner2", transition_count: 4 });
  expect(pending.plan_revisions).toHaveLength(3);
  expect(pending.generations.map((generation) => generation.closed?.by ?? "open")).toEqual([
    "replanned",
    "open",
  ]);
  expect(pending.generations[1]?.plan_sha256).toBe(
    "9d72bbf1ee4c4f9b338da20b60f48ae6ad5fd23d0748334a6001b55a0cca4c4e",
  );
  expect(pending.plan_revisions[2]?.sha256).toBe(
    "4333c24d3fa5457dce31688ff006921af4e88a6f886b7f75ba30e31646447334",
  );
  expect(pending.generations[1]?.open_iteration).toBeUndefined();
  expect(pending.generations[1]?.iterations[0]?.closed).toEqual({
    by: "replanned",
    wait_index: 2,
    closed_transition_count: 4,
  });
  const before = await fingerprint(original.runRoot);
  const bindingFailure = await validateOpenStageGenerationBinding({
    pipeline: original.pipeline,
    state: pending,
    runRoot: original.runRoot,
  });
  expect(bindingFailure).toBeNull();
  expect(await fingerprint(original.runRoot)).toBe(before);

  const previousOps = recordingOps();
  const previous = await restorePipelineV2AcceptedRunPlanInternal(
    { pipeline: original.pipeline, runRoot: original.runRoot, state: pending },
    previousOps.ops,
    "previous",
  );
  expect(selectionSummary(previous, previousOps.calls)).toEqual({
    planRevision: 2,
    calls: [
      "plan:2",
      "plan:1",
      "task:task-a:2",
      "task:task-a:1",
    ],
  });
  expect(previous.compiled_plan.plan_sha256).toBe(
    "9d72bbf1ee4c4f9b338da20b60f48ae6ad5fd23d0748334a6001b55a0cca4c4e",
  );
});

test("[BEHAVIORAL RED] historical selector gen1 resolves plan1 with exact load order", async () => {
  const main = mainFixture();
  const ops = recordingOps();
  const result = await restoreHistoricalDirect(
    { pipeline: main.pipeline, runRoot: main.runRoot, state: main.open },
    historicalSelector(1),
    ops.ops,
  );
  expect(selectionSummary(result, ops.calls)).toEqual({
    planRevision: 1,
    calls: ["plan:1", "task:task-a:1", "task:task-b:1"],
  });
});

test("[BEHAVIORAL RED] historical selector gen2 resolves plan2 with exact load order", async () => {
  const main = mainFixture();
  const ops = recordingOps();
  const result = await restoreHistoricalDirect(
    { pipeline: main.pipeline, runRoot: main.runRoot, state: main.open },
    historicalSelector(2),
    ops.ops,
  );
  expect(selectionSummary(result, ops.calls)).toEqual({
    planRevision: 2,
    calls: [
      "plan:2",
      "plan:1",
      "task:task-a:1",
      "task:task-b:1",
      "task:task-c:1",
    ],
  });
});

test("[BEHAVIORAL RED] surrogate short-history selector gen1 resolves plan1 while gen2 stays open", async () => {
  const main = mainFixture();
  const ops = recordingOps();
  const result = await restoreHistoricalDirect(
    { pipeline: main.pipeline, runRoot: main.runRoot, state: main.shortHistory },
    historicalSelector(1),
    ops.ops,
  );
  expect(selectionSummary(result, ops.calls)).toEqual({
    planRevision: 1,
    calls: ["plan:1", "task:task-a:1", "task:task-b:1"],
  });
});

test("[BEHAVIORAL RED] pending-replan historical gen2 resolves plan2 while plan3 is latest", async () => {
  const main = mainFixture();
  const ops = recordingOps();
  const result = await restoreHistoricalDirect(
    { pipeline: main.pipeline, runRoot: main.runRoot, state: main.pendingReplan },
    historicalSelector(2),
    ops.ops,
  );
  expect(selectionSummary(result, ops.calls)).toEqual({
    planRevision: 2,
    calls: [
      "plan:2",
      "plan:1",
      "task:task-a:1",
      "task:task-b:1",
      "task:task-c:1",
    ],
  });
});

test("[BEHAVIORAL RED] original rev61 historical gen1 resolves plan1 with exact load order", async () => {
  const original = original61Fixture();
  const ops = recordingOps();
  const result = await restoreHistoricalDirect(
    { pipeline: original.pipeline, runRoot: original.runRoot, state: original.state },
    historicalSelector(1),
    ops.ops,
  );
  expect(selectionSummary(result, ops.calls)).toEqual({
    planRevision: 1,
    calls: [
      "plan:1",
      "task:task-alpha:1",
      "task:task-beta:1",
      "task:task-gamma:1",
    ],
  });
});

test("[GREEN CONTROL / COINCIDENT] original rev61 historical gen2 resolves plan2", async () => {
  const original = original61Fixture();
  const ops = recordingOps();
  const result = await restoreHistoricalDirect(
    { pipeline: original.pipeline, runRoot: original.runRoot, state: original.state },
    historicalSelector(2),
    ops.ops,
  );
  expect(selectionSummary(result, ops.calls)).toEqual({
    planRevision: 2,
    calls: [
      "plan:2",
      "plan:1",
      "task:task-alpha:2",
      "task:task-alpha:1",
      "task:task-beta:1",
      "task:task-gamma:1",
    ],
  });
});

test("[BEHAVIORAL RED] original rev72 replanned gen1 resolves plan1 with exact load order", async () => {
  const original = original72Fixture();
  const ops = recordingOps();
  const result = await restoreHistoricalDirect(
    { pipeline: original.pipeline, runRoot: original.runRoot, state: original.state },
    historicalSelector(1),
    ops.ops,
  );
  expect(selectionSummary(result, ops.calls)).toEqual({
    planRevision: 1,
    calls: ["plan:1", "task:task-a:1"],
  });
});

test("[BEHAVIORAL RED] original rev72 replanned gen2 resolves plan2 with exact load order", async () => {
  const original = original72Fixture();
  const ops = recordingOps();
  const result = await restoreHistoricalDirect(
    { pipeline: original.pipeline, runRoot: original.runRoot, state: original.state },
    historicalSelector(2),
    ops.ops,
  );
  expect(selectionSummary(result, ops.calls)).toEqual({
    planRevision: 2,
    calls: [
      "plan:2",
      "plan:1",
      "task:task-a:2",
      "task:task-a:1",
    ],
  });
});

test("[BEHAVIORAL RED] original pending-replan historical gen2 resolves plan2 while plan3 is latest", async () => {
  const original = original72Fixture();
  const ops = recordingOps();
  const result = await restoreHistoricalDirect(
    { pipeline: original.pipeline, runRoot: original.runRoot, state: original.pendingReplan },
    historicalSelector(2),
    ops.ops,
  );
  expect(selectionSummary(result, ops.calls)).toEqual({
    planRevision: 2,
    calls: [
      "plan:2",
      "plan:1",
      "task:task-a:2",
      "task:task-a:1",
    ],
  });
});

test("[BEHAVIORAL RED] original rev72 historical selector index 99 fails invalid_state with validated state attached", async () => {
  const original = original72Fixture();
  const ops = recordingOps();
  const outcome = await capture(
    restoreHistoricalDirect(
      { pipeline: original.pipeline, runRoot: original.runRoot, state: original.state },
      historicalSelector(99),
      ops.ops,
    ),
  );
  expect(outcomeSummary(outcome, ops.calls)).toEqual({
    ok: false,
    errorName: "PipelineV2RunPlanRestoreError",
    reason: "invalid_state",
    state: "attached",
    calls: [],
  });
  expect(outcome.ok).toBe(false);
  if (!outcome.ok) {
    expect(outcome.error).toBeInstanceOf(PipelineV2RunPlanRestoreError);
    const error = outcome.error as PipelineV2RunPlanRestoreError;
    expect(error.reason).toBe("invalid_state");
    expect(error.state).not.toBeNull();
    expect(Object.isFrozen(error.state)).toBe(true);
    expect(error.state).toEqual(original.state);
  }
  expect(ops.calls).toEqual([]);
});

test("[BEHAVIORAL RED] historical selector generationIndex 0 with forged pipeline rejects invalid_options before provenance or state reads", async () => {
  const original = original72Fixture();
  const forgedPipeline = JSON.parse(JSON.stringify(original.pipeline)) as ResolvedPipelineV2;
  let stateReads = 0;
  const stateProxy = new Proxy(cloneState(original.state) as unknown as Record<string, unknown>, {
    get(target, property) {
      stateReads += 1;
      return target[property as string];
    },
  });
  const ops = recordingOps();
  const outcome = await capture(
    restorePipelineV2AcceptedRunPlanInternal(
      {
        pipeline: forgedPipeline,
        runRoot: original.runRoot,
        state: stateProxy,
      },
      ops.ops,
      historicalSelector(0) as never,
    ),
  );
  expect({ ...outcomeSummary(outcome, ops.calls), stateReads }).toEqual({
    ok: false,
    errorName: "PipelineV2RunPlanRestoreError",
    reason: "invalid_options",
    state: "null",
    calls: [],
    stateReads: 0,
  });
});

const malformedSelectorVariants: ReadonlyArray<[string, unknown]> = [
  ["index zero", { kind: "historical_generation", generationIndex: 0 }],
  ["negative index", { kind: "historical_generation", generationIndex: -1 }],
  ["fractional index", { kind: "historical_generation", generationIndex: 1.5 }],
  ["unsafe index", { kind: "historical_generation", generationIndex: Number.MAX_SAFE_INTEGER + 1 }],
  ["unknown kind", { kind: "unknown", generationIndex: 1 }],
  ["extra field", { kind: "historical_generation", generationIndex: 1, extra: true }],
  ["null selector", null],
  ["unknown string selector", "other"],
];
for (const [variant, selector] of malformedSelectorVariants) {
  test(`[BEHAVIORAL RED] malformed historical selector ${variant} fails invalid_options before any artifact load`, async () => {
    const original = original72Fixture();
    const ops = recordingOps();
    const outcome = await capture(
      restoreHistoricalDirect(
        { pipeline: original.pipeline, runRoot: original.runRoot, state: original.state },
        selector,
        ops.ops,
      ),
    );
    expect(outcomeSummary(outcome, ops.calls)).toEqual({
      ok: false,
      errorName: "PipelineV2RunPlanRestoreError",
      reason: "invalid_options",
      state: "null",
      calls: [],
    });
  });
}

test("[BEHAVIORAL RED] ambiguous ledger digest refuses before artifact reads", async () => {
  const main = mainFixture();
  const ambiguous = cloneState(main.open);
  const plan2Record = ambiguous.plan_revisions[1] as unknown as { sha256: string };
  const plan3Record = ambiguous.plan_revisions[2] as unknown as {
    sha256: string;
    previous_sha256: string | null;
  };
  plan2Record.sha256 = plan3Record.sha256;
  plan3Record.previous_sha256 = plan2Record.sha256;
  (ambiguous.generations[1] as unknown as { plan_sha256: string }).plan_sha256 =
    plan3Record.sha256;
  expect(() => validatePipelineV2RunState(ambiguous)).not.toThrow();
  const ops = recordingOps();
  const outcome = await capture(
    restoreHistoricalDirect(
      { pipeline: main.pipeline, runRoot: main.runRoot, state: ambiguous },
      historicalSelector(2),
      ops.ops,
    ),
  );
  expect(outcomeSummary(outcome, ops.calls)).toEqual({
    ok: false,
    errorName: "PipelineV2RunPlanRestoreError",
    reason: "invalid_state",
    state: "attached",
    calls: [],
  });
});

for (const [generationIndex, expectedCalls] of [
  [1, ["plan:1"]],
  [2, ["plan:2", "plan:1"]],
] as const) {
  test(`[BEHAVIORAL RED] surrogate historical gen${generationIndex} with missing plan1 fails artifact_missing`, async () => {
    const main = mainFixture();
    const copy = await copyRunRoot(main.runRoot);
    await rm(join(copy.runRoot, "run-plan", "plans", "1.json"));
    const ops = recordingOps();
    const outcome = await capture(
      restoreHistoricalDirect(
        { pipeline: main.pipeline, runRoot: copy.runRoot, state: main.open },
        historicalSelector(generationIndex),
        ops.ops,
      ),
    );
    expect(outcomeSummary(outcome, ops.calls)).toEqual({
      ok: false,
      errorName: "PipelineV2RunPlanRestoreError",
      reason: "artifact_missing",
      state: "attached",
      calls: [...expectedCalls],
    });
  });
}

for (const [generationIndex, expectedCalls] of [
  [1, ["plan:1"]],
  [2, ["plan:2", "plan:1"]],
] as const) {
  test(`[BEHAVIORAL RED] surrogate historical gen${generationIndex} with foreign plan1 preserves the store conflict`, async () => {
    const main = mainFixture();
    const copy = await copyRunRoot(main.runRoot);
    await overwriteArtifact(
      join(copy.runRoot, "run-plan", "plans", "1.json"),
      foreignPlan().canonical_json,
    );
    const ops = recordingOps();
    const outcome = await capture(
      restoreHistoricalDirect(
        { pipeline: main.pipeline, runRoot: copy.runRoot, state: main.open },
        historicalSelector(generationIndex),
        ops.ops,
      ),
    );
    expect(outcomeSummary(outcome, ops.calls)).toEqual({
      ok: false,
      errorName: "PipelineV2RunPlanStoreError",
      reason: "conflict",
      state: "none",
      calls: [...expectedCalls],
    });
  });
}

for (const [generationIndex, expectedCalls] of [
  [1, ["plan:1"]],
  [2, ["plan:2", "plan:1"]],
] as const) {
  test(`[BEHAVIORAL RED] surrogate historical gen${generationIndex} with inconsistent plan1 fails artifact_mismatch`, async () => {
    const main = mainFixture();
    const copy = await copyRunRoot(main.runRoot);
    await overwriteArtifact(
      join(copy.runRoot, "run-plan", "plans", "1.json"),
      alternatePlan1(main).canonical_json,
    );
    const ops = recordingOps();
    const outcome = await capture(
      restoreHistoricalDirect(
        { pipeline: main.pipeline, runRoot: copy.runRoot, state: main.open },
        historicalSelector(generationIndex),
        ops.ops,
      ),
    );
    expect(outcomeSummary(outcome, ops.calls)).toEqual({
      ok: false,
      errorName: "PipelineV2RunPlanRestoreError",
      reason: "artifact_mismatch",
      state: "attached",
      calls: [...expectedCalls],
    });
  });
}

for (const [generationIndex, expectedCalls] of [
  [1, ["plan:1"]],
  [2, ["plan:2", "plan:1"]],
] as const) {
  test(`[BEHAVIORAL RED] original rev72 gen${generationIndex} with missing plan1 fails artifact_missing`, async () => {
    const original = original72Fixture();
    const copy = await copyRunRoot(original.runRoot, ORIG72_RUN_ID);
    await rm(join(copy.runRoot, "run-plan", "plans", "1.json"));
    const ops = recordingOps();
    const outcome = await capture(
      restoreHistoricalDirect(
        { pipeline: original.pipeline, runRoot: copy.runRoot, state: original.state },
        historicalSelector(generationIndex),
        ops.ops,
      ),
    );
    expect(outcomeSummary(outcome, ops.calls)).toEqual({
      ok: false,
      errorName: "PipelineV2RunPlanRestoreError",
      reason: "artifact_missing",
      state: "attached",
      calls: [...expectedCalls],
    });
  });
}

for (const [generationIndex, expectedCalls] of [
  [1, ["plan:1"]],
  [2, ["plan:2", "plan:1"]],
] as const) {
  test(`[BEHAVIORAL RED] original rev72 gen${generationIndex} with foreign plan1 preserves the store conflict`, async () => {
    const original = original72Fixture();
    const copy = await copyRunRoot(original.runRoot, ORIG72_RUN_ID);
    await overwriteArtifact(
      join(copy.runRoot, "run-plan", "plans", "1.json"),
      originalPlan1Foreign(original),
    );
    const ops = recordingOps();
    const outcome = await capture(
      restoreHistoricalDirect(
        { pipeline: original.pipeline, runRoot: copy.runRoot, state: original.state },
        historicalSelector(generationIndex),
        ops.ops,
      ),
    );
    expect(outcomeSummary(outcome, ops.calls)).toEqual({
      ok: false,
      errorName: "PipelineV2RunPlanStoreError",
      reason: "conflict",
      state: "none",
      calls: [...expectedCalls],
    });
  });
}

for (const [generationIndex, expectedCalls] of [
  [1, ["plan:1"]],
  [2, ["plan:2", "plan:1"]],
] as const) {
  test(`[BEHAVIORAL RED] original rev72 gen${generationIndex} with inconsistent plan1 fails artifact_mismatch`, async () => {
    const original = original72Fixture();
    const copy = await copyRunRoot(original.runRoot, ORIG72_RUN_ID);
    await overwriteArtifact(
      join(copy.runRoot, "run-plan", "plans", "1.json"),
      originalPlan1Inconsistent(original),
    );
    const ops = recordingOps();
    const outcome = await capture(
      restoreHistoricalDirect(
        { pipeline: original.pipeline, runRoot: copy.runRoot, state: original.state },
        historicalSelector(generationIndex),
        ops.ops,
      ),
    );
    expect(outcomeSummary(outcome, ops.calls)).toEqual({
      ok: false,
      errorName: "PipelineV2RunPlanRestoreError",
      reason: "artifact_mismatch",
      state: "attached",
      calls: [...expectedCalls],
    });
  });
}

for (const mode of ["missing", "foreign", "inconsistent"] as const) {
  test(`[GREEN CONTROL / COINCIDENT] original rev72 gen3 resolves plan3 with plan1 ${mode}`, async () => {
    const original = original72Fixture();
    const copy = await copyRunRoot(original.runRoot, ORIG72_RUN_ID);
    const artifact = join(copy.runRoot, "run-plan", "plans", "1.json");
    if (mode === "missing") {
      await rm(artifact);
    } else if (mode === "foreign") {
      await overwriteArtifact(artifact, originalPlan1Foreign(original));
    } else {
      await overwriteArtifact(artifact, originalPlan1Inconsistent(original));
    }
    const ops = recordingOps();
    const result = await restoreHistoricalDirect(
      { pipeline: original.pipeline, runRoot: copy.runRoot, state: original.state },
      historicalSelector(3),
      ops.ops,
    );
    expect(selectionSummary(result, ops.calls)).toEqual({
      planRevision: 3,
      calls: [
        "plan:3",
        "plan:2",
        "task:task-a:3",
        "task:task-a:2",
      ],
    });
  });
}

test("[BEHAVIORAL RED] historical next_stage gen1 resolves plan1 with exact load order", async () => {
  const main = mainFixture();
  const ops = recordingOps();
  const result = await restoreHistoricalDirect(
    { pipeline: main.pipeline, runRoot: main.runRoot, state: main.open },
    historicalSelector(1),
    ops.ops,
  );
  expect(selectionSummary(result, ops.calls)).toEqual({
    planRevision: 1,
    calls: ["plan:1", "task:task-a:1", "task:task-b:1"],
  });
});

test("[BEHAVIORAL RED] historical replanned gen2 resolves plan2 with exact load order", async () => {
  const main = mainFixture();
  const ops = recordingOps();
  const result = await restoreHistoricalDirect(
    { pipeline: main.pipeline, runRoot: main.runRoot, state: main.open },
    historicalSelector(2),
    ops.ops,
  );
  expect(selectionSummary(result, ops.calls)).toEqual({
    planRevision: 2,
    calls: [
      "plan:2",
      "plan:1",
      "task:task-a:1",
      "task:task-b:1",
      "task:task-c:1",
    ],
  });
});

test("[BEHAVIORAL RED] orphan artifacts never select a historical plan", async () => {
  const main = mainFixture();
  const copy = await copyRunRoot(main.runRoot);
  const orphanTask = preparedTask("task-z", 1, null, "planning_proposal", "ORPHAN-BODY");
  const orphanPlan = preparedPlan(4, main.plan3.sha256, 6, [
    stageSpec("stage-1", [{ task: main.taskA2, id: "task-a" }]),
  ]);
  await publishPipelineV2TaskRevision(copy.runRoot, orphanTask.manifest);
  await publishPipelineV2PlanRevision(copy.runRoot, orphanPlan.manifest);
  const before = await fingerprint(copy.runRoot);
  const ops = recordingOps();
  const result = await restoreHistoricalDirect(
    { pipeline: main.pipeline, runRoot: copy.runRoot, state: main.open },
    historicalSelector(1),
    ops.ops,
  );
  expect(selectionSummary(result, ops.calls)).toEqual({
    planRevision: 1,
    calls: ["plan:1", "task:task-a:1", "task:task-b:1"],
  });
  expect(await fingerprint(copy.runRoot)).toBe(before);
});

test("[GREEN CONTROL / COINCIDENT] surrogate historical gen3 remains independently resolvable with plan1 missing/foreign/inconsistent", async () => {
  const main = mainFixture();
  for (const mode of ["missing", "foreign", "inconsistent"] as const) {
    const copy = await copyRunRoot(main.runRoot);
    const artifact = join(copy.runRoot, "run-plan", "plans", "1.json");
    if (mode === "missing") {
      await rm(artifact);
    } else if (mode === "foreign") {
      await overwriteArtifact(artifact, foreignPlan().canonical_json);
    } else {
      await overwriteArtifact(artifact, alternatePlan1(main).canonical_json);
    }
    const ops = recordingOps();
    const result = await restoreHistoricalDirect(
      { pipeline: main.pipeline, runRoot: copy.runRoot, state: main.open },
      historicalSelector(3),
      ops.ops,
    );
    expect(selectionSummary(result, ops.calls)).toEqual({
      planRevision: 3,
      calls: [
        "plan:3",
        "plan:2",
        "task:task-a:2",
        "task:task-a:1",
        "task:task-b:1",
        "task:task-c:1",
      ],
    });
  }
});

test("[GREEN CONTROL / COINCIDENT] historical gen3 open and final_stage resolve plan3 on the surrogate fixture", async () => {
  const main = mainFixture();
  for (const state of [main.open, main.finalStage]) {
    const ops = recordingOps();
    const result = await restoreHistoricalDirect(
      { pipeline: main.pipeline, runRoot: main.runRoot, state },
      historicalSelector(3),
      ops.ops,
    );
    expect(selectionSummary(result, ops.calls)).toEqual({
      planRevision: 3,
      calls: [
        "plan:3",
        "plan:2",
        "task:task-a:2",
        "task:task-a:1",
        "task:task-b:1",
        "task:task-c:1",
      ],
    });
  }
});

test("[IMPORT-ONLY RED] new module export surface, single-call and instance happy paths", async () => {
  const mod = await loadNewModule();
  expect(Object.keys(mod).sort()).toEqual([
    "createPipelineV2HistoricalPlanResolver",
    "resolvePipelineV2GenerationPlan",
  ]);
  const main = mainFixture();
  const expected = [
    [1, 1, ["plan:1", "task:task-a:1", "task:task-b:1"]],
    [
      2,
      2,
      ["plan:2", "plan:1", "task:task-a:1", "task:task-b:1", "task:task-c:1"],
    ],
    [
      3,
      3,
      [
        "plan:3",
        "plan:2",
        "task:task-a:2",
        "task:task-a:1",
        "task:task-b:1",
        "task:task-c:1",
      ],
    ],
  ] as const;
  const resolver = mod.createPipelineV2HistoricalPlanResolver({
    pipeline: main.pipeline,
    runRoot: main.runRoot,
    state: main.open,
  });
  for (const [generationIndex, revision, calls] of expected) {
    const ops = recordingOps();
    const single = await mod.resolvePipelineV2GenerationPlan(
      {
        pipeline: main.pipeline,
        runRoot: main.runRoot,
        state: main.open,
        generationIndex,
      },
      ops.ops,
    );
    expect(single.compiled_plan.plan_revision).toBe(revision);
    expect(single.generation.index).toBe(generationIndex);
    expect(ops.calls).toEqual([...calls]);
    const result = await resolver.resolveGeneration(generationIndex);
    expect(Object.keys(result).sort()).toEqual([
      "compiled_plan",
      "compiled_stage",
      "generation",
      "plan_record",
      "state",
    ]);
    expect(result.compiled_plan.plan_revision).toBe(revision);
    expect(result.generation.index).toBe(generationIndex);
    expect(result.generation.plan_sha256).toBe(result.plan_record.sha256);
    expect(result.plan_record.revision).toBe(result.plan_record.index);
    expect(result.compiled_plan.plan_revision).toBe(result.plan_record.revision);
    expect(result.compiled_plan.plan_sha256).toBe(result.plan_record.sha256);
    expect(result.compiled_plan.origin_execution).toBe(result.plan_record.origin_execution);
    expect(result.compiled_stage).toBe(
      compiledStageForGenerationBinding(result.compiled_plan, result.generation),
    );
    expect(compiledPipelineV2RunPlanStageFor(result.compiled_plan, "stage-1")).toBe(result.compiled_stage);
    expect(Object.isFrozen(result)).toBe(true);
    expect(Object.isFrozen(result.state)).toBe(true);
  }
});

test("[IMPORT-ONLY RED] resolver pins snapshot S0 and isolates caller mutation during pending load", async () => {
  const mod = await loadNewModule();
  const main = mainFixture();
  const mutable = cloneState(main.open);
  const loadBarrier = createLoaderBarrier();
  const calls: string[] = [];
  const real = recordingOps();
  const ops: PipelineV2RunPlanRestoreOps = {
    loadPlanRevision: async (runRoot, revision) => {
      calls.push(`plan:${revision}`);
      loadBarrier.enter();
      await loadBarrier.releasePromise;
      return await real.ops.loadPlanRevision(runRoot, revision);
    },
    loadTaskRevision: async (runRoot, taskId, revision) => {
      calls.push(`task:${taskId}:${revision}`);
      return await real.ops.loadTaskRevision(runRoot, taskId, revision);
    },
  };
  const resolver = mod.createPipelineV2HistoricalPlanResolver(
    { pipeline: main.pipeline, runRoot: main.runRoot, state: mutable },
    ops,
  );
  (mutable.plan_revisions[0] as { sha256: string }).sha256 = "7".repeat(64);
  (mutable.generations[2] as { stage_id: string }).stage_id = "mutated-stage";
  (mutable.generations[2] as { plan_sha256: string }).plan_sha256 = "8".repeat(64);
  const pending = resolver.resolveGeneration(3);
  await loadBarrier.entered;
  (mutable.plan_revisions[2] as { sha256: string }).sha256 = "9".repeat(64);
  (mutable.plan_revisions[2] as { origin_execution: number }).origin_execution = 999;
  loadBarrier.release();
  const result = await pending;
  expect(result.compiled_plan.plan_revision).toBe(3);
  expect(result.generation.stage_id).toBe("stage-1");
  expect(result.plan_record.sha256).toBe(main.plan3.sha256);
  const second = await resolver.resolveGeneration(3);
  expect(second.state).toBe(result.state);
  expect(second.compiled_plan).toBe(result.compiled_plan);
  expect(Object.isFrozen(result.state)).toBe(true);
  expect(result.state).not.toBe(mutable);

  const proxiedBase = cloneState(main.open);
  let stateReads = 0;
  const stateProxy = new Proxy(proxiedBase as unknown as Record<string, unknown>, {
    get(target, property) {
      stateReads += 1;
      return target[property as string];
    },
  });
  const proxyResolver = mod.createPipelineV2HistoricalPlanResolver({
    pipeline: main.pipeline,
    runRoot: main.runRoot,
    state: stateProxy,
  });
  const readsAfterConstruction = stateReads;
  const proxyResult = await proxyResolver.resolveGeneration(1);
  expect(proxyResult.compiled_plan.plan_revision).toBe(1);
  expect(stateReads).toBe(readsAfterConstruction);
});

test("[IMPORT-ONLY RED] resolver errors reference S0 by identity and restore-origin errors stay frozen and equivalent", async () => {
  const mod = await loadNewModule();
  const main = mainFixture();
  const resolver = mod.createPipelineV2HistoricalPlanResolver({
    pipeline: main.pipeline,
    runRoot: main.runRoot,
    state: main.open,
  });
  const valid = await resolver.resolveGeneration(1);
  const s0 = valid.state;
  const absent = await capture(resolver.resolveGeneration(4));
  expect(absent.ok).toBe(false);
  if (!absent.ok) {
    expect(absent.error).toBeInstanceOf(PipelineV2RunPlanRestoreError);
    expect((absent.error as PipelineV2RunPlanRestoreError).reason).toBe("invalid_state");
    expect((absent.error as PipelineV2RunPlanRestoreError).state).toBe(s0);
  }

  const mutated = cloneState(main.open);
  (mutated.generations[1] as { stage_position: number }).stage_position = 2;
  expect(() => validatePipelineV2RunState(mutated)).not.toThrow();
  const membershipResolver = mod.createPipelineV2HistoricalPlanResolver({
    pipeline: main.pipeline,
    runRoot: main.runRoot,
    state: mutated,
  });
  const membershipValid = await membershipResolver.resolveGeneration(1);
  const membership = await capture(membershipResolver.resolveGeneration(2));
  expect(membership.ok).toBe(false);
  if (!membership.ok) {
    expect(membership.error).toBeInstanceOf(PipelineV2RunPlanRestoreError);
    expect((membership.error as PipelineV2RunPlanRestoreError).reason).toBe("pipeline_mismatch");
    expect((membership.error as PipelineV2RunPlanRestoreError).state).toBe(membershipValid.state);
  }

  const ambiguous = cloneState(main.open);
  const ambiguousPlan2 = ambiguous.plan_revisions[1] as unknown as { sha256: string };
  const ambiguousPlan3 = ambiguous.plan_revisions[2] as unknown as {
    sha256: string;
    previous_sha256: string | null;
  };
  ambiguousPlan2.sha256 = ambiguousPlan3.sha256;
  ambiguousPlan3.previous_sha256 = ambiguousPlan2.sha256;
  (ambiguous.generations[1] as unknown as { plan_sha256: string }).plan_sha256 =
    ambiguousPlan3.sha256;
  expect(() => validatePipelineV2RunState(ambiguous)).not.toThrow();
  const ambiguousResolver = mod.createPipelineV2HistoricalPlanResolver({
    pipeline: main.pipeline,
    runRoot: main.runRoot,
    state: ambiguous,
  });
  const ambiguousValid = await ambiguousResolver.resolveGeneration(1);
  const ambiguousError = await capture(ambiguousResolver.resolveGeneration(2));
  expect(ambiguousError.ok).toBe(false);
  if (!ambiguousError.ok) {
    expect(ambiguousError.error).toBeInstanceOf(PipelineV2RunPlanRestoreError);
    expect((ambiguousError.error as PipelineV2RunPlanRestoreError).reason).toBe("invalid_state");
    expect((ambiguousError.error as PipelineV2RunPlanRestoreError).state).toBe(ambiguousValid.state);
  }

  const storeConflictCopy = await copyRunRoot(main.runRoot);
  await overwriteArtifact(
    join(storeConflictCopy.runRoot, "run-plan", "plans", "1.json"),
    foreignPlan().canonical_json,
  );
  const storeConflictOps = recordingOps();
  const storeConflictResolver = mod.createPipelineV2HistoricalPlanResolver(
    { pipeline: main.pipeline, runRoot: storeConflictCopy.runRoot, state: main.shortHistory },
    storeConflictOps.ops,
  );
  const storeConflictError = await capture(storeConflictResolver.resolveGeneration(1));
  expect(storeConflictError.ok).toBe(false);
  if (!storeConflictError.ok) {
    expect(storeConflictError.error).toBeInstanceOf(PipelineV2RunPlanStoreError);
    expect((storeConflictError.error as PipelineV2RunPlanStoreError).reason).toBe("conflict");
    expect(storeConflictError.error).not.toBeInstanceOf(PipelineV2RunPlanRestoreError);
  }
  expect(storeConflictOps.calls).toEqual(["plan:1"]);

  const copy = await copyRunRoot(main.runRoot);
  await rm(join(copy.runRoot, "run-plan", "plans", "1.json"));
  const restoreErrorResolver = mod.createPipelineV2HistoricalPlanResolver({
    pipeline: main.pipeline,
    runRoot: copy.runRoot,
    state: main.open,
  });
  const openS0 = await restoreErrorResolver.resolveGeneration(3);
  const restoreError = await capture(restoreErrorResolver.resolveGeneration(1));
  expect(restoreError.ok).toBe(false);
  if (!restoreError.ok) {
    expect(restoreError.error).toBeInstanceOf(PipelineV2RunPlanRestoreError);
    expect((restoreError.error as PipelineV2RunPlanRestoreError).reason).toBe("artifact_missing");
    const attached = (restoreError.error as PipelineV2RunPlanRestoreError).state;
    expect(attached).not.toBeNull();
    expect(Object.isFrozen(attached)).toBe(true);
    expect(attached).toEqual(main.open);
  }
  expect(openS0.compiled_plan.plan_revision).toBe(3);
});

test("[IMPORT-ONLY RED] resolver provenance, malformed inputs and mixed-failure precedence", async () => {
  const mod = await loadNewModule();
  const main = mainFixture();
  const malformedCases: Array<{ name: string; run: () => Promise<unknown> }> = [
    {
      name: "null options",
      run: async () => await mod.resolvePipelineV2GenerationPlan(null as never),
    },
    {
      name: "non-object options",
      run: async () => await mod.resolvePipelineV2GenerationPlan(42 as never),
    },
    {
      name: "missing pipeline",
      run: async () =>
        await mod.resolvePipelineV2GenerationPlan({
          runRoot: main.runRoot,
          state: main.open,
          generationIndex: 1,
        } as never),
    },
    {
      name: "missing runRoot",
      run: async () =>
        await mod.resolvePipelineV2GenerationPlan({
          pipeline: main.pipeline,
          state: main.open,
          generationIndex: 1,
        } as never),
    },
    {
      name: "missing state",
      run: async () =>
        await mod.resolvePipelineV2GenerationPlan({
          pipeline: main.pipeline,
          runRoot: main.runRoot,
          generationIndex: 1,
        } as never),
    },
    {
      name: "missing generationIndex",
      run: async () =>
        await mod.resolvePipelineV2GenerationPlan({
          pipeline: main.pipeline,
          runRoot: main.runRoot,
          state: main.open,
        } as never),
    },
    {
      name: "invalid generationIndex",
      run: async () =>
        await mod.resolvePipelineV2GenerationPlan({
          pipeline: main.pipeline,
          runRoot: main.runRoot,
          state: main.open,
          generationIndex: 0,
        }),
    },
    {
      name: "malformed ops",
      run: async () =>
        await mod.resolvePipelineV2GenerationPlan(
          {
            pipeline: main.pipeline,
            runRoot: main.runRoot,
            state: main.open,
            generationIndex: 1,
          },
          null as never,
        ),
    },
  ];
  for (const item of malformedCases) {
    const outcome = await capture(item.run());
    expect(outcome.ok, item.name).toBe(false);
    if (!outcome.ok) {
      expect(outcome.error, item.name).toBeInstanceOf(PipelineV2RunPlanRestoreError);
      expect((outcome.error as PipelineV2RunPlanRestoreError).reason, item.name).toBe("invalid_options");
      expect((outcome.error as PipelineV2RunPlanRestoreError).state, item.name).toBeNull();
    }
  }

  let stateReads = 0;
  const stateProxy = new Proxy(cloneState(main.open) as unknown as Record<string, unknown>, {
    get(target, property) {
      stateReads += 1;
      return target[property as string];
    },
  });
  let pipelineTraps = 0;
  const pipelineProxy = new Proxy(main.pipeline as unknown as Record<string, unknown>, {
    get(target, property) {
      pipelineTraps += 1;
      return target[property as string];
    },
  }) as unknown as ResolvedPipelineV2;
  const provenanceCause = await capture(
    (async () =>
      mod.createPipelineV2HistoricalPlanResolver({
        pipeline: pipelineProxy,
        runRoot: main.runRoot,
        state: stateProxy,
      }))(),
  );
  expect(provenanceCause.ok).toBe(false);
  if (!provenanceCause.ok) {
    expect(provenanceCause.error).toBeInstanceOf(PipelineError);
    expect((provenanceCause.error as Error).constructor).toBe(PipelineError);
    expect(provenanceCause.error).not.toBeInstanceOf(PipelineV2RunPlanRestoreError);
    expect(provenanceCause.error).not.toBeInstanceOf(PipelineV2RunPlanStoreError);
  }
  expect(pipelineTraps).toBe(0);
  expect(stateReads).toBe(0);

  const malformedStateCause = await capture(
    (async () =>
      mod.createPipelineV2HistoricalPlanResolver({
        pipeline: main.pipeline,
        runRoot: main.runRoot,
        state: { schema_version: 13 },
      }))(),
  );
  expect(malformedStateCause.ok).toBe(false);
  if (!malformedStateCause.ok) {
    expect(malformedStateCause.error).toBeInstanceOf(PipelineV2RunPlanRestoreError);
    expect((malformedStateCause.error as PipelineV2RunPlanRestoreError).reason).toBe("invalid_state");
    expect((malformedStateCause.error as PipelineV2RunPlanRestoreError).state).toBeNull();
  }

  const unknownDigestState = cloneState(main.open);
  (unknownDigestState.generations[0] as { plan_sha256: string }).plan_sha256 = "1".repeat(64);
  expect(() => validatePipelineV2RunState(unknownDigestState)).toThrow();
  const unknownDigestCause = await capture(
    (async () =>
      mod.createPipelineV2HistoricalPlanResolver({
        pipeline: main.pipeline,
        runRoot: main.runRoot,
        state: unknownDigestState,
      }))(),
  );
  expect(unknownDigestCause.ok).toBe(false);
  if (!unknownDigestCause.ok) {
    expect(unknownDigestCause.error).toBeInstanceOf(PipelineV2RunPlanRestoreError);
    expect((unknownDigestCause.error as PipelineV2RunPlanRestoreError).reason).toBe("invalid_state");
    expect((unknownDigestCause.error as PipelineV2RunPlanRestoreError).state).toBeNull();
  }

  const identityMismatch = cloneState(main.open);
  (identityMismatch.pipeline as { execution_snapshot_sha256: string }).execution_snapshot_sha256 = "9".repeat(64);
  expect(() => validatePipelineV2RunState(identityMismatch)).not.toThrow();
  const mixedOps = recordingOps();
  const mixedResolver = mod.createPipelineV2HistoricalPlanResolver(
    { pipeline: main.pipeline, runRoot: main.runRoot, state: identityMismatch },
    mixedOps.ops,
  );
  const mixedAbsent = await capture(mixedResolver.resolveGeneration(99));
  expect(mixedAbsent.ok).toBe(false);
  if (!mixedAbsent.ok) {
    expect(mixedAbsent.error).toBeInstanceOf(PipelineV2RunPlanRestoreError);
    expect((mixedAbsent.error as PipelineV2RunPlanRestoreError).reason).toBe("invalid_state");
    expect((mixedAbsent.error as PipelineV2RunPlanRestoreError).state).not.toBeNull();
    expect((mixedAbsent.error as PipelineV2RunPlanRestoreError).state).toEqual(identityMismatch);
  }
  expect(mixedOps.calls).toEqual([]);
  const mixedExisting = await capture(mixedResolver.resolveGeneration(3));
  expect(mixedExisting.ok).toBe(false);
  if (!mixedExisting.ok) {
    expect(mixedExisting.error).toBeInstanceOf(PipelineV2RunPlanRestoreError);
    expect((mixedExisting.error as PipelineV2RunPlanRestoreError).reason).toBe("pipeline_mismatch");
  }
  expect(mixedOps.calls).toEqual([]);

  const forgedIndexCause = await capture(
    mod.resolvePipelineV2GenerationPlan(
      {
        pipeline: pipelineProxy,
        runRoot: main.runRoot,
        state: stateProxy,
        generationIndex: 0,
      },
      recordingOps().ops,
    ),
  );
  expect(forgedIndexCause.ok).toBe(false);
  if (!forgedIndexCause.ok) {
    expect(forgedIndexCause.error).toBeInstanceOf(PipelineV2RunPlanRestoreError);
    expect((forgedIndexCause.error as PipelineV2RunPlanRestoreError).reason).toBe("invalid_options");
  }
  expect(stateReads).toBe(0);
});

test("[IMPORT-ONLY RED] resolver cache shares same-plan loads, isolates plans/failures/membership, and retries failures", async () => {
  const mod = await loadNewModule();
  const main = mainFixture();
  const same = samePlanFixture();

  const invalidSecond = cloneState(same.state);
  (invalidSecond.generations[1] as { stage_id: string }).stage_id = "stage-1";
  expect(() => validatePipelineV2RunState(invalidSecond)).not.toThrow();
  const sharedOps = recordingOps();
  const sharedResolved = await mod.createPipelineV2HistoricalPlanResolver(
    { pipeline: same.pipeline, runRoot: same.runRoot, state: invalidSecond },
    sharedOps.ops,
  );
  const first = await sharedResolved.resolveGeneration(1);
  const s0 = first.state;
  const loadsAfterFirst = sharedOps.calls.length;
  expect(sharedOps.calls).toEqual(["plan:1", "task:task-a:1", "task:task-b:1"]);
  const membershipFailure = await capture(sharedResolved.resolveGeneration(2));
  expect(membershipFailure.ok).toBe(false);
  if (!membershipFailure.ok) {
    expect((membershipFailure.error as PipelineV2RunPlanRestoreError).reason).toBe("pipeline_mismatch");
    expect((membershipFailure.error as PipelineV2RunPlanRestoreError).state).toBe(s0);
  }
  expect(sharedOps.calls.length).toBe(loadsAfterFirst);
  const firstAgain = await sharedResolved.resolveGeneration(1);
  expect(firstAgain.compiled_plan).toBe(first.compiled_plan);
  expect(sharedOps.calls.length).toBe(loadsAfterFirst);

  const invalidFirst = mod.createPipelineV2HistoricalPlanResolver({
    pipeline: same.pipeline,
    runRoot: same.runRoot,
    state: invalidSecond,
  });
  const invalidFirstError = await capture(invalidFirst.resolveGeneration(2));
  expect(invalidFirstError.ok).toBe(false);
  if (!invalidFirstError.ok) {
    expect((invalidFirstError.error as PipelineV2RunPlanRestoreError).reason).toBe("pipeline_mismatch");
  }
  const invalidFirstS0 = await invalidFirst.resolveGeneration(1).then((result) => result.state).catch(() => null);
  expect(invalidFirstS0).not.toBeNull();
  expect(invalidFirstS0).not.toBe(s0);

  const sameLoadBarrier = createLoaderBarrier();
  const concurrentCalls: string[] = [];
  const concurrentOpsValue: PipelineV2RunPlanRestoreOps = {
    loadPlanRevision: async (runRoot, revision) => {
      concurrentCalls.push(`plan:${revision}`);
      sameLoadBarrier.enter();
      await sameLoadBarrier.releasePromise;
      return await productionRunPlanRestoreOps.loadPlanRevision(runRoot, revision);
    },
    loadTaskRevision: async (runRoot, taskId, revision) => {
      concurrentCalls.push(`task:${taskId}:${revision}`);
      return await productionRunPlanRestoreOps.loadTaskRevision(runRoot, taskId, revision);
    },
  };
  const concurrent = mod.createPipelineV2HistoricalPlanResolver(
    { pipeline: same.pipeline, runRoot: same.runRoot, state: same.state },
    concurrentOpsValue,
  );
  const pendingOne = concurrent.resolveGeneration(1);
  const pendingTwo = concurrent.resolveGeneration(2);
  await sameLoadBarrier.entered;
  sameLoadBarrier.release();
  const [one, two] = await Promise.all([pendingOne, pendingTwo]);
  expect(one.compiled_plan).toBe(two.compiled_plan);
  expect(one.state).toBe(two.state);
  expect(concurrentCalls).toEqual(["plan:1", "task:task-a:1", "task:task-b:1"]);

  const differentBarriers = new Map<number, LoaderBarrier>([
    [1, createLoaderBarrier()],
    [3, createLoaderBarrier()],
  ]);
  const differentCalls: string[] = [];
  const differentOps: PipelineV2RunPlanRestoreOps = {
    loadPlanRevision: async (runRoot, revision) => {
      differentCalls.push(`plan:${revision}`);
      const barrier = differentBarriers.get(revision);
      if (barrier !== undefined) {
        barrier.enter();
        await barrier.releasePromise;
      }
      return await productionRunPlanRestoreOps.loadPlanRevision(runRoot, revision);
    },
    loadTaskRevision: async (runRoot, taskId, revision) => {
      differentCalls.push(`task:${taskId}:${revision}`);
      return await productionRunPlanRestoreOps.loadTaskRevision(runRoot, taskId, revision);
    },
  };
  const different = mod.createPipelineV2HistoricalPlanResolver(
    { pipeline: main.pipeline, runRoot: main.runRoot, state: main.open },
    differentOps,
  );
  const pendingPlan1 = different.resolveGeneration(1);
  const pendingPlan3 = different.resolveGeneration(3);
  await Promise.all([differentBarriers.get(1)!.entered, differentBarriers.get(3)!.entered]);
  expect(differentCalls).toContain("plan:1");
  expect(differentCalls).toContain("plan:3");
  differentBarriers.get(3)!.release();
  const result3 = await pendingPlan3;
  expect(result3.compiled_plan.plan_revision).toBe(3);
  differentBarriers.get(1)!.release();
  const result1 = await pendingPlan1;
  expect(result1.compiled_plan.plan_revision).toBe(1);
  expect(result1.state).toBe(result3.state);
  expect(differentCalls.filter((entry) => entry === "plan:1")).toHaveLength(1);
  expect(differentCalls.filter((entry) => entry === "plan:3")).toHaveLength(1);

  let failFirstPlanLoad = true;
  const injectedFailure = new Error("injected-loader-failure");
  const failureBarrier = createLoaderBarrier();
  const retryCalls: string[] = [];
  const retryOps: PipelineV2RunPlanRestoreOps = {
    loadPlanRevision: async (runRoot, revision) => {
      retryCalls.push(`plan:${revision}`);
      if (revision === 1 && failFirstPlanLoad) {
        failFirstPlanLoad = false;
        failureBarrier.enter();
        await failureBarrier.releasePromise;
        throw injectedFailure;
      }
      return await productionRunPlanRestoreOps.loadPlanRevision(runRoot, revision);
    },
    loadTaskRevision: async (runRoot, taskId, revision) => {
      retryCalls.push(`task:${taskId}:${revision}`);
      return await productionRunPlanRestoreOps.loadTaskRevision(runRoot, taskId, revision);
    },
  };
  const retryState = cloneState(main.open);
  const retry = mod.createPipelineV2HistoricalPlanResolver(
    { pipeline: main.pipeline, runRoot: main.runRoot, state: retryState },
    retryOps,
  );
  const cachedUnrelated = await retry.resolveGeneration(3);
  expect(cachedUnrelated.compiled_plan.plan_revision).toBe(3);
  const plan3LoadsBeforeFailure = retryCalls.filter((entry) => entry === "plan:3").length;
  expect(plan3LoadsBeforeFailure).toBe(1);
  // Boundary after warming plan3: the warm load already read task-a:1 as
  // task-a:2's immediate predecessor.
  const afterWarmBoundary = retryCalls.length;
  expect(retryCalls.slice(0, afterWarmBoundary).filter((entry) => entry === "task:task-a:1")).toHaveLength(1);
  const failedWaiterA = retry.resolveGeneration(1);
  const failedWaiterB = retry.resolveGeneration(1);
  await failureBarrier.entered;
  failureBarrier.release();
  const [failedA, failedB] = await Promise.all([capture(failedWaiterA), capture(failedWaiterB)]);
  expect(failedA.ok).toBe(false);
  expect(failedB.ok).toBe(false);
  if (!failedA.ok && !failedB.ok) {
    expect(failedA.error).toBe(injectedFailure);
    expect(failedB.error).toBe(injectedFailure);
  }
  expect(retryCalls.slice(afterWarmBoundary)).toEqual(["plan:1"]);
  (retryState.plan_revisions[0] as { sha256: string }).sha256 = "7".repeat(64);
  const beforeRetryBoundary = retryCalls.length;
  const retried = await retry.resolveGeneration(1);
  expect(retried.compiled_plan.plan_revision).toBe(1);
  expect(retryCalls.slice(beforeRetryBoundary)).toEqual([
    "plan:1",
    "task:task-a:1",
    "task:task-b:1",
  ]);
  expect(retried.state).not.toBe(retryState);
  expect(retried.state).toBe(cachedUnrelated.state);
  expect(retried.plan_record.sha256).toBe(main.plan1.sha256);
  const beforeCachedAgainBoundary = retryCalls.length;
  const cachedUnrelatedAgain = await retry.resolveGeneration(3);
  expect(retryCalls.slice(beforeCachedAgainBoundary)).toEqual([]);
  expect(cachedUnrelatedAgain.compiled_plan).toBe(cachedUnrelated.compiled_plan);
  expect(cachedUnrelatedAgain.state).toBe(cachedUnrelated.state);
  expect(retryCalls.filter((entry) => entry === "plan:3")).toHaveLength(1);

  const opsA = recordingOps();
  const opsB = recordingOps();
  const resolverA = mod.createPipelineV2HistoricalPlanResolver(
    { pipeline: main.pipeline, runRoot: main.runRoot, state: main.open },
    opsA.ops,
  );
  const resolverB = mod.createPipelineV2HistoricalPlanResolver(
    { pipeline: main.pipeline, runRoot: main.runRoot, state: main.open },
    opsB.ops,
  );
  await resolverA.resolveGeneration(1);
  await resolverB.resolveGeneration(1);
  expect(opsA.calls).toEqual(["plan:1", "task:task-a:1", "task:task-b:1"]);
  expect(opsB.calls).toEqual(["plan:1", "task:task-a:1", "task:task-b:1"]);

  const singleOpsA = recordingOps();
  const singleOpsB = recordingOps();
  await mod.resolvePipelineV2GenerationPlan(
    { pipeline: main.pipeline, runRoot: main.runRoot, state: main.open, generationIndex: 1 },
    singleOpsA.ops,
  );
  await mod.resolvePipelineV2GenerationPlan(
    { pipeline: main.pipeline, runRoot: main.runRoot, state: main.open, generationIndex: 1 },
    singleOpsB.ops,
  );
  expect(singleOpsA.calls).toEqual(["plan:1", "task:task-a:1", "task:task-b:1"]);
  expect(singleOpsB.calls).toEqual(["plan:1", "task:task-a:1", "task:task-b:1"]);
});

test("[IMPORT-ONLY RED] generation lifecycle resolution and surrogate short-history stage position/stage-id mutations", async () => {
  const mod = await loadNewModule();
  const main = mainFixture();
  const lifecycle: Array<{
    name: string;
    state: PipelineV2RunState;
    generationIndex: number;
    revision: number;
  }> = [
    { name: "next_stage generation", state: main.open, generationIndex: 1, revision: 1 },
    { name: "replanned generation", state: main.open, generationIndex: 2, revision: 2 },
    { name: "open generation", state: main.open, generationIndex: 3, revision: 3 },
    { name: "final_stage generation", state: main.finalStage, generationIndex: 3, revision: 3 },
    { name: "pending-replan generation", state: main.pendingReplan, generationIndex: 2, revision: 2 },
  ];
  for (const item of lifecycle) {
    const resolver = mod.createPipelineV2HistoricalPlanResolver({
      pipeline: main.pipeline,
      runRoot: main.runRoot,
      state: item.state,
    });
    const result = await resolver.resolveGeneration(item.generationIndex);
    expect(result.compiled_plan.plan_revision, item.name).toBe(item.revision);
    expect(result.generation.index, item.name).toBe(item.generationIndex);
  }

  const positionMutation = cloneState(main.shortHistory);
  (positionMutation.generations[0] as { stage_position: number }).stage_position = 2;
  expect(() => validatePipelineV2RunState(positionMutation)).not.toThrow();
  const positionResolver = mod.createPipelineV2HistoricalPlanResolver({
    pipeline: main.pipeline,
    runRoot: main.runRoot,
    state: positionMutation,
  });
  const positionValid = await positionResolver.resolveGeneration(2);
  const positionError = await capture(positionResolver.resolveGeneration(1));
  expect(positionError.ok).toBe(false);
  if (!positionError.ok) {
    expect(positionError.error).toBeInstanceOf(PipelineV2RunPlanRestoreError);
    expect((positionError.error as PipelineV2RunPlanRestoreError).reason).toBe("pipeline_mismatch");
    expect((positionError.error as PipelineV2RunPlanRestoreError).state).toBe(positionValid.state);
  }

  const stageMutation = cloneState(main.shortHistory);
  (stageMutation.generations[0] as { stage_id: string }).stage_id = "stage-gamma";
  expect(() => validatePipelineV2RunState(stageMutation)).not.toThrow();
  const stageResolver = mod.createPipelineV2HistoricalPlanResolver({
    pipeline: main.pipeline,
    runRoot: main.runRoot,
    state: stageMutation,
  });
  const stageError = await capture(stageResolver.resolveGeneration(1));
  expect(stageError.ok).toBe(false);
  if (!stageError.ok) {
    expect(stageError.error).toBeInstanceOf(PipelineV2RunPlanRestoreError);
    expect((stageError.error as PipelineV2RunPlanRestoreError).reason).toBe("pipeline_mismatch");
  }
  expect((await stageResolver.resolveGeneration(2)).compiled_plan.plan_revision).toBe(2);
});

test("[IMPORT-ONLY RED] gen1-valid/gen2-invalid position/stage/template/artifact and same-plan cache isolation", async () => {
  const mod = await loadNewModule();
  const main = mainFixture();
  const mutate = (mutator: (state: PipelineV2RunState) => void): PipelineV2RunState => {
    const state = cloneState(main.open);
    mutator(state);
    expect(() => validatePipelineV2RunState(state)).not.toThrow();
    return state;
  };
  const invalidStates: Array<{ name: string; state: PipelineV2RunState }> = [
    {
      name: "position",
      state: mutate((state) => {
        (state.generations[1] as { stage_position: number }).stage_position = 2;
      }),
    },
    {
      name: "stage",
      state: mutate((state) => {
        (state.generations[1] as { stage_id: string }).stage_id = "stage-gamma";
      }),
    },
    {
      name: "template",
      state: mutate((state) => {
        (state.generations[1] as { template_id: string }).template_id = "testing";
      }),
    },
  ];
  for (const item of invalidStates) {
    const resolver = mod.createPipelineV2HistoricalPlanResolver({
      pipeline: main.pipeline,
      runRoot: main.runRoot,
      state: item.state,
    });
    const gen1First = await resolver.resolveGeneration(1);
    expect(gen1First.compiled_plan.plan_revision, `${item.name} gen1 valid`).toBe(1);
    const gen2 = await capture(resolver.resolveGeneration(2));
    expect(gen2.ok, `${item.name} gen2 invalid`).toBe(false);
    if (!gen2.ok) {
      expect((gen2.error as PipelineV2RunPlanRestoreError).reason, `${item.name} reason`).toBe("pipeline_mismatch");
      expect((gen2.error as PipelineV2RunPlanRestoreError).state, `${item.name} S0 identity`).toBe(gen1First.state);
    }
    const gen1Again = await resolver.resolveGeneration(1);
    expect(gen1Again.compiled_plan, `${item.name} cache plan identity`).toBe(gen1First.compiled_plan);
  }

  const copy = await copyRunRoot(main.runRoot);
  await rm(join(copy.runRoot, "run-plan", "tasks", "task-c", "1.json"));
  const artifactResolver = mod.createPipelineV2HistoricalPlanResolver({
    pipeline: main.pipeline,
    runRoot: copy.runRoot,
    state: main.open,
  });
  const gen1 = await artifactResolver.resolveGeneration(1);
  expect(gen1.compiled_plan.plan_revision).toBe(1);
  const gen2 = await capture(artifactResolver.resolveGeneration(2));
  expect(gen2.ok).toBe(false);
  if (!gen2.ok) {
    expect((gen2.error as PipelineV2RunPlanRestoreError).reason).toBe("artifact_missing");
    expect((gen2.error as PipelineV2RunPlanRestoreError).state).toEqual(main.open);
  }

  const same = samePlanFixture();
  const sameInvalid = cloneState(same.state);
  (sameInvalid.generations[1] as { stage_id: string }).stage_id = "stage-1";
  expect(() => validatePipelineV2RunState(sameInvalid)).not.toThrow();
  const sameOps = recordingOps();
  const sameResolver = mod.createPipelineV2HistoricalPlanResolver(
    { pipeline: same.pipeline, runRoot: same.runRoot, state: sameInvalid },
    sameOps.ops,
  );
  await sameResolver.resolveGeneration(1);
  const sameLoads = sameOps.calls.length;
  const failedMembership = await capture(sameResolver.resolveGeneration(2));
  expect(failedMembership.ok).toBe(false);
  if (!failedMembership.ok) {
    expect((failedMembership.error as PipelineV2RunPlanRestoreError).reason).toBe("pipeline_mismatch");
  }
  expect(sameOps.calls.length).toBe(sameLoads);
  expect((await sameResolver.resolveGeneration(1)).compiled_plan.plan_revision).toBe(1);
});

test("[IMPORT-ONLY RED] historical gen3 stays independent, orphan artifacts do not select plans, and reads are read-only", async () => {
  const mod = await loadNewModule();
  const main = mainFixture();
  for (const mode of ["missing", "foreign", "inconsistent"] as const) {
    const copy = await copyRunRoot(main.runRoot);
    const artifact = join(copy.runRoot, "run-plan", "plans", "1.json");
    if (mode === "missing") {
      await rm(artifact);
    } else if (mode === "foreign") {
      await overwriteArtifact(artifact, foreignPlan().canonical_json);
    } else {
      await overwriteArtifact(artifact, alternatePlan1(main).canonical_json);
    }
    const before = await fingerprint(copy.runRoot);
    const ops = recordingOps();
    const resolver = mod.createPipelineV2HistoricalPlanResolver(
      { pipeline: main.pipeline, runRoot: copy.runRoot, state: main.open },
      ops.ops,
    );
    const result = await resolver.resolveGeneration(3);
    expect(result.compiled_plan.plan_revision, `gen3 ${mode}`).toBe(3);
    expect(ops.calls, `gen3 ${mode} load order`).toEqual([
      "plan:3",
      "plan:2",
      "task:task-a:2",
      "task:task-a:1",
      "task:task-b:1",
      "task:task-c:1",
    ]);
    expect(await fingerprint(copy.runRoot), `gen3 ${mode} read-only`).toBe(before);
  }

  const copy = await copyRunRoot(main.runRoot);
  const orphanTask = preparedTask("task-z", 1, null, "planning_proposal", "ORPHAN-BODY");
  const orphanPlan = preparedPlan(4, main.plan3.sha256, 6, [
    stageSpec("stage-1", [{ task: main.taskA2, id: "task-a" }]),
  ]);
  await publishPipelineV2TaskRevision(copy.runRoot, orphanTask.manifest);
  await publishPipelineV2PlanRevision(copy.runRoot, orphanPlan.manifest);
  const orphanBefore = await fingerprint(copy.runRoot);
  const orphanResolver = mod.createPipelineV2HistoricalPlanResolver({
    pipeline: main.pipeline,
    runRoot: copy.runRoot,
    state: main.open,
  });
  const gen1 = await orphanResolver.resolveGeneration(1);
  const gen2 = await orphanResolver.resolveGeneration(2);
  expect(gen1.compiled_plan.plan_revision).toBe(1);
  expect(gen2.compiled_plan.plan_revision).toBe(2);
  expect(await fingerprint(copy.runRoot)).toBe(orphanBefore);
});

test("[IMPORT-ONLY RED] original rev61 historical gen1 stage_position/stage_id mutations reject gen1 and keep gen2 valid", async () => {
  const mod = await loadNewModule();
  const original = original61Fixture();
  const cases: Array<{ name: string; mutate: (state: PipelineV2RunState) => void }> = [
    {
      name: "stage_position 1 to 2",
      mutate: (state) => {
        (state.generations[0] as unknown as { stage_position: number }).stage_position = 2;
      },
    },
    {
      name: "stage_id to stage-gamma",
      mutate: (state) => {
        (state.generations[0] as unknown as { stage_id: string }).stage_id = "stage-gamma";
      },
    },
  ];
  for (const item of cases) {
    const mutated = cloneState(original.state);
    item.mutate(mutated);
    expect(() => validatePipelineV2RunState(mutated), `${item.name} validation`).not.toThrow();
    if (item.name === "stage_position 1 to 2") {
      expect(mutated.generations[0]?.stage_position).toBe(2);
      expect(mutated.generations[0]?.stage_id).toBe("stage-alpha");
    } else {
      expect(mutated.generations[0]?.stage_id).toBe("stage-gamma");
      expect(mutated.generations[0]?.stage_position).toBe(1);
    }
    expect(mutated.generations[0]?.plan_sha256).toBe(
      "33709f0f911bba8cc7197e2b4fe44f148a02fbebd9baf7dc170f02ac623f1695",
    );
    expect(mutated.generations[1]).toEqual(original.state.generations[1]);
    const resolver = mod.createPipelineV2HistoricalPlanResolver({
      pipeline: original.pipeline,
      runRoot: original.runRoot,
      state: mutated,
    });
    const gen2 = await resolver.resolveGeneration(2);
    expect(gen2.compiled_plan.plan_revision, `${item.name} gen2 revision`).toBe(2);
    expect(gen2.compiled_plan.plan_sha256, `${item.name} gen2 plan digest`).toBe(
      "a6d53a4b21e3ccf76fe76755410f0e7eba3aa50b15b797ccd450d7accaa0b5b8",
    );
    const gen1 = await capture(resolver.resolveGeneration(1));
    expect(gen1.ok, `${item.name} gen1 invalid`).toBe(false);
    if (!gen1.ok) {
      expect(gen1.error).toBeInstanceOf(PipelineV2RunPlanRestoreError);
      expect((gen1.error as PipelineV2RunPlanRestoreError).reason, `${item.name} reason`).toBe(
        "pipeline_mismatch",
      );
      expect((gen1.error as PipelineV2RunPlanRestoreError).state, `${item.name} S0 identity`).toBe(
        gen2.state,
      );
    }
  }
});

test("[IMPORT-ONLY RED] original rev72 pending-replan and two-replan lifecycle resolution is independent of authorization", async () => {
  const mod = await loadNewModule();
  const original = original72Fixture();
  const pendingResolver = mod.createPipelineV2HistoricalPlanResolver({
    pipeline: original.pipeline,
    runRoot: original.runRoot,
    state: original.pendingReplan,
  });
  const pendingGen2 = await pendingResolver.resolveGeneration(2);
  expect(pendingGen2.compiled_plan.plan_revision).toBe(2);
  expect(pendingGen2.compiled_plan.plan_sha256).toBe(
    "9d72bbf1ee4c4f9b338da20b60f48ae6ad5fd23d0748334a6001b55a0cca4c4e",
  );
  expect(pendingGen2.generation.closed).toBeUndefined();
  expect(pendingGen2.generation.open_iteration).toBeUndefined();
  expect(pendingGen2.generation.iterations[0]?.closed).toEqual({
    by: "replanned",
    wait_index: 2,
    closed_transition_count: 4,
  });
  const pendingGen1 = await pendingResolver.resolveGeneration(1);
  expect(pendingGen1.compiled_plan.plan_revision).toBe(1);
  expect(pendingGen1.compiled_plan.plan_sha256).toBe(
    "215b35b43eae51dd5fbc374466d4dabcad3eee8f8705ef4de02b984734a4edf5",
  );

  const resolver = mod.createPipelineV2HistoricalPlanResolver({
    pipeline: original.pipeline,
    runRoot: original.runRoot,
    state: original.state,
  });
  const expected = [
    [1, 1, "215b35b43eae51dd5fbc374466d4dabcad3eee8f8705ef4de02b984734a4edf5", "replanned"],
    [2, 2, "9d72bbf1ee4c4f9b338da20b60f48ae6ad5fd23d0748334a6001b55a0cca4c4e", "replanned"],
    [3, 3, "4333c24d3fa5457dce31688ff006921af4e88a6f886b7f75ba30e31646447334", undefined],
  ] as const;
  for (const [generationIndex, revision, digest, closedBy] of expected) {
    const result = await resolver.resolveGeneration(generationIndex);
    expect(result.compiled_plan.plan_revision).toBe(revision);
    expect(result.compiled_plan.plan_sha256).toBe(digest);
    expect(result.plan_record.sha256).toBe(digest);
    expect(result.generation.closed?.by).toBe(closedBy);
    expect(result.compiled_stage).toBe(
      compiledStageForGenerationBinding(result.compiled_plan, result.generation),
    );
  }
  expect(original.state.generations.map((generation) => generation.closed?.by ?? "open")).toEqual([
    "replanned",
    "replanned",
    "open",
  ]);
});

test("[IMPORT-ONLY RED] same-plan distinct-stage sequential resolution shares one plan and selects stage-1 then stage-gamma", async () => {
  const mod = await loadNewModule();
  const same = samePlanFixture();
  expect(same.state.plan_revisions).toHaveLength(1);
  expect(same.state.generations.map((generation) => [generation.stage_id, generation.stage_position])).toEqual([
    ["stage-1", 1],
    ["stage-gamma", 2],
  ]);
  const ops = recordingOps();
  const resolver = mod.createPipelineV2HistoricalPlanResolver(
    { pipeline: same.pipeline, runRoot: same.runRoot, state: same.state },
    ops.ops,
  );
  const gen1 = await resolver.resolveGeneration(1);
  const gen2 = await resolver.resolveGeneration(2);
  expect(gen1.compiled_plan).toBe(gen2.compiled_plan);
  expect(gen1.state).toBe(gen2.state);
  expect(Object.isFrozen(gen1.state)).toBe(true);
  expect(gen1.generation).not.toBe(gen2.generation);
  expect(gen1.generation.index).toBe(1);
  expect(gen1.generation.stage_id).toBe("stage-1");
  expect(gen1.generation.stage_position).toBe(1);
  expect(gen2.generation.index).toBe(2);
  expect(gen2.generation.stage_id).toBe("stage-gamma");
  expect(gen2.generation.stage_position).toBe(2);
  expect(gen1.generation.plan_sha256).toBe(same.plan1.sha256);
  expect(gen2.generation.plan_sha256).toBe(same.plan1.sha256);
  expect(gen1.compiled_stage).not.toBe(gen2.compiled_stage);
  expect(gen1.compiled_stage).toBe(
    compiledStageForGenerationBinding(gen1.compiled_plan, gen1.generation),
  );
  expect(gen2.compiled_stage).toBe(
    compiledStageForGenerationBinding(gen2.compiled_plan, gen2.generation),
  );
  expect(gen1.compiled_stage.id).toBe("stage-1");
  expect(gen2.compiled_stage.id).toBe("stage-gamma");
  expect(gen1.plan_record).toEqual(gen2.plan_record);
  expect(ops.calls).toEqual(["plan:1", "task:task-a:1", "task:task-b:1"]);
});

test("[IMPORT-ONLY RED] same-plan distinct-stage concurrent resolution shares one restoration and validates memberships independently", async () => {
  const mod = await loadNewModule();
  const same = samePlanFixture();
  const barrier = createLoaderBarrier();
  const calls: string[] = [];
  const ops: PipelineV2RunPlanRestoreOps = {
    loadPlanRevision: async (runRoot, revision) => {
      calls.push(`plan:${revision}`);
      barrier.enter();
      await barrier.releasePromise;
      return await productionRunPlanRestoreOps.loadPlanRevision(runRoot, revision);
    },
    loadTaskRevision: async (runRoot, taskId, revision) => {
      calls.push(`task:${taskId}:${revision}`);
      return await productionRunPlanRestoreOps.loadTaskRevision(runRoot, taskId, revision);
    },
  };
  const resolver = mod.createPipelineV2HistoricalPlanResolver(
    { pipeline: same.pipeline, runRoot: same.runRoot, state: same.state },
    ops,
  );
  const pendingGen1 = resolver.resolveGeneration(1);
  const pendingGen2 = resolver.resolveGeneration(2);
  await barrier.entered;
  barrier.release();
  const [gen1, gen2] = await Promise.all([pendingGen1, pendingGen2]);
  expect(gen1.compiled_plan).toBe(gen2.compiled_plan);
  expect(gen1.state).toBe(gen2.state);
  expect(gen1.generation.index).toBe(1);
  expect(gen1.generation.stage_id).toBe("stage-1");
  expect(gen1.generation.stage_position).toBe(1);
  expect(gen2.generation.index).toBe(2);
  expect(gen2.generation.stage_id).toBe("stage-gamma");
  expect(gen2.generation.stage_position).toBe(2);
  expect(gen1.compiled_stage).not.toBe(gen2.compiled_stage);
  expect(gen1.compiled_stage.id).toBe("stage-1");
  expect(gen2.compiled_stage.id).toBe("stage-gamma");
  expect(gen1.compiled_stage).toBe(
    compiledStageForGenerationBinding(gen1.compiled_plan, gen1.generation),
  );
  expect(gen2.compiled_stage).toBe(
    compiledStageForGenerationBinding(gen2.compiled_plan, gen2.generation),
  );
  expect(calls).toEqual(["plan:1", "task:task-a:1", "task:task-b:1"]);
});

test("[IMPORT-ONLY RED] runtime ops injection is captured once and omitted ops use production loaders", async () => {
  const mod = await loadNewModule();
  const main = mainFixture();
  const reads: string[] = [];
  const calls: string[] = [];
  const opsProxy = new Proxy(
    {
      loadPlanRevision: async (runRoot: string, revision: number) => {
        calls.push(`plan:${revision}`);
        return await productionRunPlanRestoreOps.loadPlanRevision(runRoot, revision);
      },
      loadTaskRevision: async (runRoot: string, taskId: string, revision: number) => {
        calls.push(`task:${taskId}:${revision}`);
        return await productionRunPlanRestoreOps.loadTaskRevision(runRoot, taskId, revision);
      },
      hostile: "HOSTILE-OPS-FIELD",
    },
    {
      get(target, property) {
        reads.push(String(property));
        return (target as Record<string, unknown>)[property as string];
      },
    },
  ) as unknown as PipelineV2RunPlanRestoreOps;
  const resolver = mod.createPipelineV2HistoricalPlanResolver(
    { pipeline: main.pipeline, runRoot: main.runRoot, state: main.open },
    opsProxy,
  );
  expect(reads).toEqual(["loadPlanRevision", "loadTaskRevision"]);
  const result = await resolver.resolveGeneration(1);
  expect(result.compiled_plan.plan_revision).toBe(1);
  expect(calls).toEqual(["plan:1", "task:task-a:1", "task:task-b:1"]);
  expect(reads).toEqual(["loadPlanRevision", "loadTaskRevision"]);

  let productionReads = 0;
  const state = cloneState(main.open);
  const stateProxy = new Proxy(state as unknown as Record<string, unknown>, {
    get(target, property) {
      productionReads += 1;
      return target[property as string];
    },
  });
  const defaultResolver = mod.createPipelineV2HistoricalPlanResolver({
    pipeline: main.pipeline,
    runRoot: main.runRoot,
    state: stateProxy,
  });
  const afterConstruction = productionReads;
  const defaultResult = await defaultResolver.resolveGeneration(1);
  expect(defaultResult.compiled_plan.plan_revision).toBe(1);
  expect(productionReads).toBe(afterConstruction);
});

test("[IMPORT-ONLY RED] source and export restrictions for the new internal module", async () => {
  const mod = await loadNewModule();
  expect(Object.keys(mod).sort()).toEqual([
    "createPipelineV2HistoricalPlanResolver",
    "resolvePipelineV2GenerationPlan",
  ]);
  const source = await readFile(
    new URL("../src/pipeline_v2_historical_generation_plan_internal.ts", import.meta.url),
    "utf8",
  );
  expect(source).not.toMatch(/node:fs|node:fs\/promises/);
  expect(source).not.toMatch(/pipeline_v2_run_plan_store/);
  expect(source).not.toMatch(/from "\.\/pipeline_v2_run_plan_restore\.ts"/);
  expect(source).not.toMatch(/JSON\.parse|JSON\.stringify|createHash|WeakMap|WeakSet/);
  expect(source).not.toMatch(/canonicalJson|preparePipelineV2RunPlanCandidate|compilePipelineV2RunPlanCandidate/);
  expect(source).not.toMatch(/pipeline_v2_coordinator|pipeline_v2_runner|main\.ts|pipeline_v2_state_sink/);
  expect(source).not.toMatch(/pipeline_v2_generation_binding_validation_internal|validateOpenStageGenerationBinding/);
  expect(source).not.toMatch(/publishPipelineV2|dispatch\(|reducePipelineV2RunCommand/);
  expect(source).not.toMatch(/requireAdditional|export (const|let|var) .*cache/i);
  expect(source).not.toMatch(/\.state\s*=\s*.*compiled_plan|planCache.*state/);
  expect(source).not.toMatch(/new Map<[^>]*PipelineV2RunState/);
  const internal = await import("../src/pipeline_v2_run_plan_restore_internal.ts");
  expect(Object.keys(internal).sort()).toEqual([
    "PipelineV2RunPlanRestoreError",
    "productionRunPlanRestoreOps",
    "restorePipelineV2AcceptedRunPlanInternal",
  ]);
  const facade = await import("../src/pipeline_v2_run_plan_restore.ts");
  expect(Object.keys(facade).sort()).toEqual([
    "PipelineV2RunPlanRestoreError",
    "restorePipelineV2AcceptedRunPlan",
  ]);
});
