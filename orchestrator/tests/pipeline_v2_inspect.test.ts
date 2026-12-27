import { lstat, mkdir, mkdtemp, readFile, readdir, rm, stat, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, expect, test } from "bun:test";
import type { Stats } from "node:fs";
import {
  resumePipelineV2Run,
  type PipelineV2AgentRuntime,
  type PipelineV2CoordinatorControl,
  type PipelineV2ToolSession,
} from "../src/pipeline_v2_coordinator.ts";
import {
  acceptActivationOutputs,
  collectRunOutputs,
  evaluatePreparedDecisionState,
  prepareActivationData,
  prepareDecisionStateData,
  prepareRunProject,
  snapshotRunInputs,
  type AcceptedStateOutput,
  type PreparedActivationData,
  type RunInputBinding,
  type RunInputsSnapshot,
} from "../src/pipeline_v2_runtime.ts";
import { loadPipelineV2, type PipelineDecisionStateResult, type ResolvedPipelineV2 } from "../src/pipeline_v2.ts";
import { pipelineV2RunPipelineIdentity } from "../src/pipeline_v2_digest.ts";
import {
  parsePipelineV2RunState,
  type PipelineDecisionStateRecord,
  type PipelineV2RunState,
} from "../src/pipeline_v2_state.ts";
import { PipelineV2RunStateSink } from "../src/pipeline_v2_state_sink.ts";
import { startRoleArgs } from "./pipeline_v2_state_fixtures.ts";
import { acceptPipelineV2PlanningRunPlan } from "../src/pipeline_v2_planning_run_plan_controller.ts";
import { ensurePipelineV2StageIteration } from "../src/pipeline_v2_stage_iteration_controller.ts";
import { restorePipelineV2AcceptedRunPlan, PipelineV2RunPlanRestoreError } from "../src/pipeline_v2_run_plan_restore.ts";
import { resumePipelineV2RunAfterPlanningRunPlanHandoff } from "../src/pipeline_v2_planning_run_plan_resume_controller.ts";
import { applyPipelineV2PlanReadyContinuation } from "../src/pipeline_v2_plan_ready_auto_controller.ts";
import { applyPipelineV2ReviseTaskIntervention } from "../src/pipeline_v2_revise_task_intervention_controller.ts";
import {
  inspectPipelineV2Run,
  type PipelineV2InspectOutcome,
} from "../src/pipeline_v2_inspect.ts";
import {
  restorePipelineV2PlanningAcceptanceContext,
  restorePipelineV2RuntimeContext,
} from "../src/pipeline_v2_resume_context.ts";
import { classifyPipelineV2ResumeRecovery } from "../src/pipeline_v2_recovery.ts";
import type { WorkerLogCapture } from "../src/worker_operation.ts";
import type { PipelineV2WorkerLogState } from "../src/pipeline_v2_state.ts";
import { parseWorkerLogArtifact } from "../src/pipeline_v2_worker_log.ts";
import { publishPipelineV2WorkerLog } from "../src/pipeline_v2_worker_log_store.ts";
const V2_PROFILE_EPOCH_BINDING = { digest: "d".repeat(64), profile_count: 1 };

const V2_PROJECT_PROVENANCE_BINDING = { digest: "e".repeat(64), entry_count: 1, copy_policy_version: 1 as const };

/**
 * The versioned read-only `orchestrator inspect` command. Every state of
 * the proof matrix is materialized with the real production substrate
 * (the run-owned project copy, the run-input snapshot, the real durable
 * reducer through the real sink, the real data plane, the real planning
 * and intervention chains), the in-memory objects are dropped, and the
 * read-only inspect classifies the durable state through the single
 * authoritative recovery classifier and the authoritative restores. Every
 * test proves the zero-write guarantee with a full deterministic run-tree
 * fingerprint taken before and after the inspect call.
 */

const LOOSE_SCHEMA = {};

const MODEL_YAML = `
schema_version: 1
facts:
  - id: f1
  - id: f2
decisions:
  - id: alpha
  - id: beta
relations:
  - id: r1
    assert:
      not:
        all:
          - {fact: f1, equals: true}
          - {fact: f2, equals: true}
constraints:
  - id: c1
    when: {fact: f1, equals: true}
    forbid: [beta]
rules:
  - id: rule-a
    when: {fact: f1, equals: true}
    decision: alpha
  - id: rule-b
    when: {fact: f2, equals: true}
    decision: beta
`;

function decisionTransitions(alphaTo: string, betaTo: string): string {
  return `      - outcome: alpha
        to: ${alphaTo}
      - outcome: beta
        to: ${betaTo}
      - outcome: uncovered
        to: ${betaTo}
      - outcome: inconsistent_facts
        to: ${betaTo}
      - outcome: invalid_facts
        to: ${betaTo}`;
}

function controlPipelineYaml(runOutputs: boolean): string {
  return `
schema_version: 2
entry_state: coder
max_transitions: 20

inputs:
  - id: facts_seed
    type: json
    protected: false
    schema: schemas/loose.schema.json

outputs: ${runOutputs ? `
  - id: report
    required: true
    source:
      state_output:
        state: coder
        output: report
` : "[]"}

orchestration:
  stage_templates: []
  execution_roles:
    - state_id: coder
      role: planning
      plan_output: plan
      stage_wait:
        reason: stage_iteration_completed
        actions:
          - continue_stage
          - revise_task
    - state_id: check
      role: control
states:
  - id: coder
    type: agent
    profile: coder
    prompt: prompts/coder.md
    inputs: []
    outputs:
      - id: plan
        type: json
        schema: schemas/plan.schema.json
      - id: report
        type: json
        schema: schemas/loose.schema.json
    timeout_seconds: 60
    max_attempts: 1
    transitions:
      - outcome: completed
        to: check
  - id: check
    type: decision
    model: decisions/model.yaml
    inputs:
      - id: facts
        source:
          pipeline_input: facts_seed
    transitions:
${decisionTransitions("done", "failed_end")}
  - id: done
    type: terminal
    result: success
  - id: failed_end
    type: terminal
    result: failed
`;
}

/** The absent-optional-output pipeline: `bonus` only runs on the beta route. */
function optionalOutputPipelineYaml(): string {
  return `
schema_version: 2
entry_state: coder
max_transitions: 20

inputs:
  - id: facts_seed
    type: json
    protected: false
    schema: schemas/loose.schema.json

outputs:
  - id: report
    required: true
    source:
      state_output:
        state: coder
        output: report
  - id: extra
    required: false
    source:
      state_output:
        state: bonus
        output: extra

orchestration:
  stage_templates: []
  execution_roles:
    - state_id: coder
      role: planning
      plan_output: plan
      stage_wait:
        reason: stage_iteration_completed
        actions:
          - continue_stage
          - revise_task
    - state_id: check
      role: control
    - state_id: bonus
      role: planning
      plan_output: extra
      stage_wait:
        reason: stage_iteration_completed
        actions:
          - continue_stage
          - revise_task
states:
  - id: coder
    type: agent
    profile: coder
    prompt: prompts/coder.md
    inputs: []
    outputs:
      - id: plan
        type: json
        schema: schemas/plan.schema.json
      - id: report
        type: json
        schema: schemas/loose.schema.json
    timeout_seconds: 60
    max_attempts: 1
    transitions:
      - outcome: completed
        to: check
  - id: check
    type: decision
    model: decisions/model.yaml
    inputs:
      - id: facts
        source:
          pipeline_input: facts_seed
    transitions:
${decisionTransitions("done", "bonus")}
  - id: bonus
    type: agent
    profile: coder
    prompt: prompts/coder.md
    inputs: []
    outputs:
      - id: extra
        type: json
        schema: schemas/loose.schema.json
    timeout_seconds: 60
    max_attempts: 1
    transitions:
      - outcome: completed
        to: done
  - id: done
    type: terminal
    result: success
  - id: failed_end
    type: terminal
    result: failed
`;
}

function stageToDoneYaml(planReady: boolean): string {
  return `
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
      plan_output: plan${planReady ? `
      plan_ready:
        stage_position: 1
        initial_budget: 1` : ""}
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
        to: done
  - id: done
    type: terminal
    result: success
`;
}

/** architect (planning) -> dev_entry (stage) -> planner2 (planning, stage_wait). */
const PIPELINE_STAGE_TO_PLANNING = `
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
        to: done
  - id: done
    type: terminal
    result: success
`;

function stageToPlanningCycleYaml(planReady: boolean): string {
  const withPolicy = PIPELINE_STAGE_TO_PLANNING.replace(
    `    - state_id: planner2
      role: planning
      plan_output: plan2
      stage_wait:`,
    `    - state_id: planner2
      role: planning
      plan_output: plan2${planReady ? `
      plan_ready:
        stage_position: 1
        initial_budget: 2` : ""}
      stage_wait:`,
  );
  return withPolicy.replace("        to: done", "        to: dev_entry");
}

/** An entry-terminal pipeline with zero executions. */
const PIPELINE_ENTRY_TERMINAL = `
schema_version: 2
entry_state: done
max_transitions: 5

inputs: []

outputs: []

orchestration:
  stage_templates: []
  execution_roles: []
states:
  - id: done
    type: terminal
    result: success
`;

const PROPOSAL_R1 = {
  schema_version: 1,
  kind: "run_plan_proposal",
  stages: [{ id: "stage-1", template: "development", tasks: [{ id: "task-a", depends_on: [] }] }],
  new_tasks: [{ id: "task-a", body: "Body A" }],
};

const PROPOSAL_MULTI = {
  schema_version: 1,
  kind: "run_plan_proposal",
  stages: [
    { id: "stage-1", template: "development", tasks: [{ id: "task-a", depends_on: [] }] },
    { id: "stage-2", template: "development", tasks: [{ id: "task-b", depends_on: [] }] },
    { id: "stage-3", template: "development", tasks: [{ id: "task-c", depends_on: [] }] },
  ],
  new_tasks: [
    { id: "task-a", body: "Body A" },
    { id: "task-b", body: "Body B" },
    { id: "task-c", body: "Body C" },
  ],
};

const PROPOSAL_REPLAN_POINTER = {
  schema_version: 1,
  kind: "run_plan_proposal",
  stages: [{ id: "stage-1", template: "development", tasks: [{ id: "task-a", depends_on: [] }] }],
  new_tasks: [],
};

const PROPOSAL_R2_REORDERED = {
  schema_version: 1,
  kind: "run_plan_proposal",
  stages: [
    { id: "stage-2", template: "development", tasks: [{ id: "task-b", depends_on: [] }] },
    { id: "stage-1", template: "development", tasks: [{ id: "task-a", depends_on: [] }] },
    { id: "stage-3", template: "development", tasks: [{ id: "task-c", depends_on: [] }] },
  ],
  new_tasks: [],
};

const PROPOSAL_R2_WITHOUT_REVISED_TASK = {
  schema_version: 1,
  kind: "run_plan_proposal",
  stages: [
    { id: "stage-2", template: "development", tasks: [{ id: "task-b", depends_on: [] }] },
    { id: "stage-3", template: "development", tasks: [{ id: "task-c", depends_on: [] }] },
  ],
  new_tasks: [],
};

const PROPOSAL_R2_MOVED_REVISED_TASK = {
  schema_version: 1,
  kind: "run_plan_proposal",
  stages: [
    {
      id: "stage-2",
      template: "development",
      tasks: [
        { id: "task-b", depends_on: [] },
        { id: "task-a", depends_on: [] },
      ],
    },
    { id: "stage-3", template: "development", tasks: [{ id: "task-c", depends_on: [] }] },
  ],
  new_tasks: [],
};

const PROPOSAL_THIRD_WITHOUT_REVISED_TASK = {
  schema_version: 1,
  kind: "run_plan_proposal",
  stages: [
    {
      id: "stage-1",
      template: "development",
      tasks: [{ id: "task-b", depends_on: [] }],
    },
  ],
  new_tasks: [{ id: "task-b", body: "Body B" }],
};

const FACTS_ALPHA = JSON.stringify({ f1: true, f2: false });
const FACTS_BETA = JSON.stringify({ f1: false, f2: true });

// --- harness ---------------------------------------------------------------

interface Dirs {
  root: string;
  bundle: string;
  sources: string;
  projectSource: string;
  runRoot: string;
  stateRoot: string;
}

const ROOTS: string[] = [];

afterAll(async () => {
  for (const root of ROOTS.splice(0)) {
    await rm(root, { recursive: true, force: true });
  }
});

const RUN_ID = "inspect-run";

async function makeDirs(prefix: string): Promise<Dirs> {
  const root = await mkdtemp(join(tmpdir(), `${prefix}-`));
  ROOTS.push(root);
  const bundle = join(root, "bundle");
  await mkdir(join(bundle, "prompts"), { recursive: true });
  await mkdir(join(bundle, "schemas"), { recursive: true });
  await mkdir(join(bundle, "decisions"), { recursive: true });
  const sources = join(root, "userdata");
  await mkdir(sources, { recursive: true });
  const projectSource = join(root, "project-source");
  await mkdir(projectSource, { recursive: true });
  const stateRoot = join(root, "state");
  await mkdir(join(stateRoot, "pipeline-runs"), { recursive: true, mode: 0o700 });
  const runRoot = join(stateRoot, "pipeline-runs", RUN_ID);
  await mkdir(runRoot, { mode: 0o700 });
  return { root, bundle, sources, projectSource, runRoot, stateRoot };
}

async function writeBundle(
  dirs: Dirs,
  yaml: string,
  options: { facts?: string } = {},
): Promise<void> {
  await writeFile(join(dirs.bundle, "pipeline.yaml"), yaml);
  await writeFile(join(dirs.bundle, "prompts", "coder.md"), "IMPLEMENT-THE-TASK\n");
  await writeFile(join(dirs.bundle, "prompts", "architect.md"), "PLAN-THE-WORK\n");
  await writeFile(join(dirs.bundle, "schemas", "loose.schema.json"), JSON.stringify(LOOSE_SCHEMA));
  await writeFile(join(dirs.bundle, "schemas", "plan.schema.json"), JSON.stringify({ type: "object" }));
  await writeFile(join(dirs.bundle, "schemas", "plan2.schema.json"), JSON.stringify({ type: "object" }));
  await writeFile(join(dirs.bundle, "decisions", "model.yaml"), MODEL_YAML);
  if (yaml.includes("facts_seed")) {
    await writeFile(join(dirs.sources, "facts.json"), options.facts ?? FACTS_ALPHA);
  }
  if (yaml.includes("  - id: task")) {
    await writeFile(join(dirs.sources, "task.md"), "TASK-BODY\n");
  }
}

function bindingsFor(dirs: Dirs, pipeline: ResolvedPipelineV2): Array<{ id: string; path: string }> {
  const names: Record<string, string> = { facts_seed: "facts.json", task: "task.md" };
  return pipeline.inputs.map((input) => {
    const file = names[input.id];
    if (file === undefined) {
      throw new Error(`no source file for run input ${input.id}`);
    }
    return { id: input.id, path: join(dirs.sources, file) };
  });
}

let clock = 0;
function nextTick(): Date {
  clock += 1;
  return new Date(Date.UTC(2026, 0, 1, 0, 0, clock));
}
function resetClock(): void {
  clock = 0;
}

type CommandRecord = Record<string, unknown>;

class RecordingSink {
  readonly commands: CommandRecord[] = [];
  constructor(private readonly inner: PipelineV2RunStateSink) {}
  get snapshot(): PipelineV2RunState | null {
    return this.inner.snapshot;
  }
  get poisoned(): boolean {
    return this.inner.poisoned;
  }
  async dispatch(command: never): Promise<void> {
    this.commands.push({ ...(command as CommandRecord) });
    await this.inner.dispatch(command);
  }
}

interface Harness {
  dirs: Dirs;
  pipeline: ResolvedPipelineV2;
  recording: RecordingSink;
}
async function setupHarness(
  yaml: string,
  prefix: string,
  options: { facts?: string } = {},
): Promise<Harness> {
  const dirs = await makeDirs(prefix);
  await writeBundle(dirs, yaml, options);
  const pipeline = await loadPipelineV2(dirs.bundle);
  resetClock();
  const sink = new PipelineV2RunStateSink({
    stateRoot: dirs.stateRoot,
    runId: RUN_ID,
    now: nextTick,
  });
  return { dirs, pipeline, recording: new RecordingSink(sink) };
}

async function reopenHarness(harness: Harness): Promise<RecordingSink> {
  const real = await PipelineV2RunStateSink.open({
    stateRoot: harness.dirs.stateRoot,
    runId: RUN_ID,
    now: nextTick,
  });
  return new RecordingSink(real);
}

/** Full deterministic filesystem fingerprint: relative path, kind, mode, content. */
async function fingerprint(root: string): Promise<string> {
  const lines: string[] = [];
  const describe = (info: Stats): string =>
    info.isSymbolicLink()
      ? "symlink"
      : info.isDirectory()
        ? "dir"
        : info.isFile()
          ? "file"
          : info.isFIFO()
            ? "fifo"
            : info.isSocket()
              ? "socket"
              : "other";
  const walk = async (rel: string): Promise<void> => {
    const abs = rel === "" ? root : join(root, rel);
    const info = await lstat(abs);
    const kind = describe(info);
    if (kind === "dir") {
      lines.push(`${rel}/ dir ${info.mode.toString(8)}`);
      const entries = await readdir(abs);
      for (const entry of [...entries].sort()) {
        await walk(rel === "" ? entry : `${rel}/${entry}`);
      }
      return;
    }
    const bytes = kind === "file" ? (await readFile(abs)).toString("base64") : kind;
    lines.push(`${rel} ${kind} ${info.mode.toString(8)} ${bytes}`);
  };
  await walk("");
  return lines.join("\n");
}

const NEUTRAL_CONTROL: PipelineV2CoordinatorControl = {
  currentSignal: (): "SIGINT" | "SIGTERM" | null => null,
  freezeSignal: (): "SIGINT" | "SIGTERM" | null => null,
};

interface FakeSession {
  sessionId: string;
  runAgent(toolSession: PipelineV2ToolSession): Promise<{ status: "completed" }>;
  cleanup(): Promise<void>;
}

interface FakeRuntimeHandle {
  runtime: PipelineV2AgentRuntime;
  createCalls: Array<{ stateId: string; session: "execution" | "tool" }>;
  runCalls: string[];
  cleanupCalls: Array<{ execution: string; tool: string }>;
}

function fakeRuntime(
  cleanup: { failExecution?: boolean; failTool?: boolean } = {},
  idOffset = 0,
): FakeRuntimeHandle {
  const createCalls: FakeRuntimeHandle["createCalls"] = [];
  const runCalls: string[] = [];
  const cleanupCalls: FakeRuntimeHandle["cleanupCalls"] = [];
  let n = 0;
  const make = (stateId: string, kind: "execution" | "tool"): FakeSession => {
    n += 1;
    return {
      sessionId: `fake-${idOffset + n}`,
      runAgent: async () => {
        runCalls.push(stateId);
        return { status: "completed" as const };
      },
      cleanup: async () => {},
    };
  };
  return {
    runtime: {
      createExecutionSession: async (state: { id: string }) => {
        createCalls.push({ stateId: state.id, session: "execution" });
        return make(state.id, "execution");
      },
      createToolSession: async (state: { id: string }) => {
        createCalls.push({ stateId: state.id, session: "tool" });
        return make(state.id, "tool");
      },
      cleanupSessionsByIds: async (executionSessionId: string, toolSessionId: string) => {
        cleanupCalls.push({ execution: executionSessionId, tool: toolSessionId });
        return {
          execution: cleanup.failExecution ? ("failed" as const) : ("completed" as const),
          tool: cleanup.failTool ? ("failed" as const) : ("completed" as const),
        };
      },
    } as unknown as PipelineV2AgentRuntime,
    createCalls,
    runCalls,
    cleanupCalls,
  };
}

async function readDurableState(harness: Harness): Promise<PipelineV2RunState> {
  return parsePipelineV2RunState(await readFile(join(harness.dirs.runRoot, "state.json"), "utf8"));
}

/** The one read-only inspect call under test, with its fingerprint window. */
async function inspectRun(
  harness: Harness,
): Promise<{ before: string; after: string; outcome: PipelineV2InspectOutcome }> {
  const before = await fingerprint(harness.dirs.runRoot);
  const outcome = await inspectPipelineV2Run({ runId: RUN_ID, stateRoot: harness.dirs.stateRoot });
  const after = await fingerprint(harness.dirs.runRoot);
  return { before, after, outcome };
}

function expectReport(outcome: PipelineV2InspectOutcome): Extract<PipelineV2InspectOutcome, { ok: true }> {
  if (!outcome.ok) {
    throw new Error(`expected an inspect report, got ${JSON.stringify(outcome)}`);
  }
  return outcome;
}

function expectFailure(
  outcome: PipelineV2InspectOutcome,
  reason: Extract<PipelineV2InspectOutcome, { ok: false }>["reason"],
  options: { runRoot: string | null } = { runRoot: null },
): void {
  if (outcome.ok) {
    throw new Error(`expected an inspect failure, got ${JSON.stringify(outcome)}`);
  }
  expect(outcome.reason).toBe(reason);
  expect(outcome.exitCode).toBe(1);
  expect(Object.keys(outcome).sort()).toEqual(["exitCode", "ok", "reason", "runId", "runRoot"]);
  expect(outcome.runRoot).toBe(options.runRoot);
}

// --- prefix builders (real reducer, real data plane) ------------------------

async function prefixCreateRun(harness: Harness): Promise<RunInputsSnapshot> {
  const preparedProjectBinding017 = (await prepareRunProject(harness.dirs.projectSource, harness.dirs.runRoot)).binding;
  const runInputs = await snapshotRunInputs(
    harness.pipeline,
    bindingsFor(harness.dirs, harness.pipeline) as readonly RunInputBinding[],
    harness.dirs.runRoot,
  );
  await harness.recording.dispatch({
    kind: "create_run",
    runId: RUN_ID,
    pipeline: pipelineV2RunPipelineIdentity(harness.pipeline),
    inputs: runInputs.inputs.map((entry) => ({
      id: entry.id,
      type: entry.type,
      protected: entry.protected,
      digest: entry.digest,
    })),
    projectProvenance: preparedProjectBinding017, profileEpoch: V2_PROFILE_EPOCH_BINDING,
  } as never);
  return runInputs;
}

function transitionStepFor(
  pipeline: ResolvedPipelineV2,
  stateId: string,
  outcome: string,
): { from: string; outcome: string; to: string; transition_index: number } {
  const declared = pipeline.states.find((entry) => entry.id === stateId);
  const transitions = declared !== undefined && declared.type !== "terminal" ? declared.transitions : [];
  const index = transitions.findIndex((entry) => entry.outcome === outcome);
  const match = transitions[index];
  if (match === undefined) {
    throw new Error(`state ${stateId} declares no transition for ${outcome}`);
  }
  return { from: stateId, outcome, to: match.to, transition_index: index };
}

class PrefixWorker {
  constructor(
    private readonly activation: PreparedActivationData,
    private readonly overrides: Record<string, string> = {},
  ) {}

  async run(): Promise<void> {
    for (const port of this.activation.output_ports) {
      const override = this.overrides[port.id];
      if (port.type === "directory") {
        await mkdir(port.path, { recursive: true });
      } else if (override !== undefined) {
        await writeFile(port.path, override);
      } else if (port.type === "json") {
        await writeFile(port.path, JSON.stringify({ ok: true, port: port.id }));
      } else {
        await writeFile(port.path, `${port.id} body`);
      }
    }
  }

  async cleanup(): Promise<void> {}
}

async function runAgentActivation(
  harness: Harness,
  runInputs: RunInputsSnapshot,
  accepted: AcceptedStateOutput[],
  stateId: string,
  executionIndex: number,
  options: {
    commitTransition?: boolean;
    outputs?: Record<string, string>;
    phases?: number;
    stopAfter?: "running" | "accepted";
    publishCapture?: WorkerLogCapture;
    bindingFromArtifact?: boolean;
  } = {},
): Promise<AcceptedStateOutput[]> {
  const activation = await prepareActivationData(harness.pipeline, runInputs, accepted, stateId, executionIndex);
  const state = harness.pipeline.states.find((entry) => entry.id === stateId);
  const profile = state !== undefined && state.type === "agent" ? state.profile : "";
  await harness.recording.dispatch({
    kind: "start_agent_execution",
    stateId,
    profile,
    ...startRoleArgs(harness.pipeline, stateId, harness.recording.snapshot),
  } as never);
  const all: CommandRecord[] = [
    { kind: "agent_data_prepared" },
    { kind: "agent_execution_session_created", sessionId: `exec-${executionIndex}` },
    { kind: "agent_tool_session_created", sessionId: `tool-${executionIndex}` },
    { kind: "agent_running" },
  ];
  for (const command of all.slice(0, options.phases ?? all.length)) {
    await harness.recording.dispatch(command as never);
  }
  if (options.phases !== undefined) {
    return accepted;
  }
  const worker = new PrefixWorker(activation, options.outputs);
  await worker.run();
  if (options.publishCapture !== undefined) {
    await publishPipelineV2WorkerLog(harness.dirs.runRoot, executionIndex, options.publishCapture);
  }
  if (options.stopAfter === "running") {
    return accepted;
  }
  const records = await acceptActivationOutputs(harness.pipeline, activation);
  let workerLog: PipelineV2WorkerLogState = { status: "unavailable" };
  if (options.bindingFromArtifact === true) {
    const artifact = parseWorkerLogArtifact(
      await readFile(join(harness.dirs.runRoot, "logs", `${executionIndex}.workerlog.json`), "utf8"),
      executionIndex,
    );
    workerLog = {
      status: artifact.status,
      sha256: artifact.sha256,
      byte_count: artifact.byte_count,
      truncated_daemon: artifact.truncated_daemon,
      truncated_local: artifact.truncated_local,
    };
  }
  await harness.recording.dispatch({
    kind: "agent_outputs_accepted",
    outputs: records.map((record) => ({ id: record.output, digest: record.digest })),
    workerLog,
  } as never);
  if (options.stopAfter === "accepted") {
    return [...accepted, ...records];
  }
  await harness.recording.dispatch({ kind: "agent_cleanup_completed" } as never);
  if (options.commitTransition !== false) {
    await harness.recording.dispatch({
      kind: "transition_committed",
      step: transitionStepFor(harness.pipeline, stateId, "completed"),
      executionIndex,
    } as never);
  }
  return [...accepted, ...records];
}

function toSelectedRecord(result: PipelineDecisionStateResult): PipelineDecisionStateRecord {
  if (result.status !== "selected") {
    throw new Error(`only selected decisions in the prefix, got ${result.status}`);
  }
  return {
    status: "selected",
    outcome: result.outcome,
    decision: result.decision,
    rule_id: result.rule_id,
    active_constraint_ids: [...result.active_constraint_ids],
  };
}

async function runDecisionActivation(
  harness: Harness,
  runInputs: RunInputsSnapshot,
  accepted: AcceptedStateOutput[],
  stateId: string,
  executionIndex: number,
  options: { commitTransition?: boolean } = {},
): Promise<PipelineDecisionStateResult> {
  const prepared = await prepareDecisionStateData(harness.pipeline, runInputs, accepted, stateId, executionIndex);
  await harness.recording.dispatch({
    kind: "start_decision_execution",
    stateId,
    inputDigest: prepared.input_digest,
    ...startRoleArgs(harness.pipeline, stateId, harness.recording.snapshot),
  } as never);
  const evaluated = evaluatePreparedDecisionState(harness.pipeline, prepared);
  await harness.recording.dispatch({ kind: "decision_evaluated", result: toSelectedRecord(evaluated) } as never);
  if (options.commitTransition !== false) {
    await harness.recording.dispatch({
      kind: "transition_committed",
      step: transitionStepFor(harness.pipeline, stateId, evaluated.outcome),
      executionIndex,
    } as never);
  }
  return evaluated;
}

/** The stage prefix: plan r1 accepted, generation 1 / iteration 1 open, the planning transition committed. */
async function prefixStageEntry(
  harness: Harness,
  runInputs: RunInputsSnapshot,
  proposal: unknown = PROPOSAL_R1,
): Promise<AcceptedStateOutput[]> {
  const accepted = await runAgentActivation(harness, runInputs, [], "architect", 1, {
    commitTransition: false,
    outputs: { plan: JSON.stringify(proposal) },
  });
  await acceptPipelineV2PlanningRunPlan({ pipeline: harness.pipeline, runRoot: harness.dirs.runRoot, sink: harness.recording as never });
  const restored = await restorePipelineV2AcceptedRunPlan({
    pipeline: harness.pipeline,
    runRoot: harness.dirs.runRoot,
    state: harness.recording.snapshot,
  });
  await ensurePipelineV2StageIteration({
    compiledPlan: restored.compiled_plan,
    stageId: "stage-1",
    initialBudget: 2,
    sink: harness.recording as never,
  });
  await harness.recording.dispatch({
    kind: "transition_committed",
    step: transitionStepFor(harness.pipeline, "architect", "completed"),
    executionIndex: 1,
  } as never);
  return accepted;
}

/** The waiting state of the stage→planning flow: the settled stage window, then the recovery resume. */
async function prefixWaiting(harness: Harness): Promise<RunInputsSnapshot> {
  const runInputs = await prefixCreateRun(harness);
  const accepted = await prefixStageEntry(harness, runInputs);
  await runAgentActivation(harness, runInputs, accepted, "dev_entry", 2, { commitTransition: false });
  const reopened = await reopenHarness(harness);
  const result = await resumePipelineV2Run({
    pipeline: harness.pipeline,
    runId: RUN_ID,
    runRoot: harness.dirs.runRoot,
    sink: reopened as never,
    runtime: fakeRuntime().runtime,
  }, NEUTRAL_CONTROL);
  if (result.ok || !("waiting" in result) || result.waiting !== true) {
    throw new Error(`expected the waiting suspension, got ${JSON.stringify(result)}`);
  }
  return runInputs;
}

async function mutateGenerationRecord(
  harness: Harness,
  generationIndex: number,
  mutate: (generation: Record<string, unknown>) => void,
): Promise<void> {
  const statePath = join(harness.dirs.runRoot, "state.json");
  const raw = JSON.parse(await readFile(statePath, "utf8")) as {
    generations?: Array<Record<string, unknown>>;
  };
  const generation = raw.generations?.[generationIndex];
  if (generation === undefined) throw new Error("expected a generation record to mutate");
  mutate(generation);
  await writeFile(statePath, JSON.stringify(raw));
}

async function mutateGenerationPosition(
  harness: Harness,
  generationIndex: number,
  position: number,
): Promise<void> {
  await mutateGenerationRecord(harness, generationIndex, (generation) => {
    generation["stage_position"] = position;
  });
}

async function mutateGenerationStageId(
  harness: Harness,
  generationIndex: number,
  stageId: string,
): Promise<void> {
  await mutateGenerationRecord(harness, generationIndex, (generation) => {
    generation["stage_id"] = stageId;
  });
}

async function expectInspectBindingFailure(
  harness: Harness,
  label: string,
  reason: Extract<PipelineV2InspectOutcome, { ok: false }>["reason"] = "pipeline_mismatch",
): Promise<void> {
  const { before, after, outcome } = await inspectRun(harness);
  expect(outcome.ok, label).toBe(false);
  expectFailure(outcome, reason, { runRoot: harness.dirs.runRoot });
  expect(after, label).toBe(before);
}

async function expectContinuationBindingRefusal(
  harness: Harness,
  label: string,
  fake: FakeRuntimeHandle,
  invoke: () => Promise<unknown>,
): Promise<void> {
  const before = await fingerprint(harness.dirs.runRoot);
  const commandsBefore = harness.recording.commands.length;
  const failure = await invoke().then(
    () => null,
    (cause: unknown) => cause,
  );
  expect(failure, `${label}: thrown typed refusal`).not.toBeNull();
  expect(failure, `${label}: error owner`).toBeInstanceOf(PipelineV2RunPlanRestoreError);
  expect((failure as { reason?: unknown }).reason, `${label}: reason`).toBe("pipeline_mismatch");
  expect(harness.recording.commands.length, `${label}: commits`).toBe(commandsBefore);
  expect(fake.createCalls, `${label}: sessions`).toHaveLength(0);
  expect(fake.runCalls, `${label}: workers`).toHaveLength(0);
  expect(await fingerprint(harness.dirs.runRoot), `${label}: tree`).toBe(before);
}

async function prefixStageExecutionFailure(harness: Harness, executionIndex: number): Promise<void> {
  await harness.recording.dispatch({
    kind: "start_agent_execution",
    stateId: "dev_entry",
    profile: "coder",
    ...startRoleArgs(harness.pipeline, "dev_entry", harness.recording.snapshot),
  } as never);
  for (const command of [
    { kind: "agent_data_prepared" },
    { kind: "agent_execution_session_created", sessionId: `exec-${executionIndex}` },
    { kind: "agent_tool_session_created", sessionId: `tool-${executionIndex}` },
    { kind: "agent_running" },
    {
      kind: "agent_failed",
      reason: "worker_failed",
      sessionCleanup: { execution: "completed", tool: "completed" },
      workerLog: { status: "unavailable" },
    },
  ]) {
    await harness.recording.dispatch(command as never);
  }
}

async function prefixStageFinalizedFailure(harness: Harness): Promise<void> {
  const runInputs = await prefixCreateRun(harness);
  await prefixStageEntry(harness, runInputs);
  await prefixStageExecutionFailure(harness, 2);
  const reopened = await reopenHarness(harness);
  const result = await resumePipelineV2Run({
    pipeline: harness.pipeline,
    runId: RUN_ID,
    runRoot: harness.dirs.runRoot,
    sink: reopened as never,
    runtime: fakeRuntime().runtime,
  }, NEUTRAL_CONTROL);
  if (result.ok) {
    throw new Error(`expected the failed-run finalization, got ${JSON.stringify(result)}`);
  }
  expect((await readDurableState(harness)).status).toBe("failed");
}

async function prefixStageSucceeded(harness: Harness): Promise<void> {
  const runInputs = await prefixCreateRun(harness);
  const accepted = await prefixStageEntry(harness, runInputs);
  await runAgentActivation(harness, runInputs, accepted, "dev_entry", 2);
  await harness.recording.dispatch({
    kind: "terminal_reached",
    terminalStateId: "done",
    terminalResult: "success",
  } as never);
  const published = await collectRunOutputs(harness.pipeline, runInputs, accepted);
  await harness.recording.dispatch({
    kind: "run_outputs_published",
    outputs: published.outputs.map((entry) =>
      entry.present
        ? { id: entry.id, type: entry.type, required: entry.required, present: true, digest: entry.digest }
        : { id: entry.id, type: entry.type, required: entry.required, present: false },
    ),
  } as never);
  await harness.recording.dispatch({ kind: "run_succeeded" } as never);
}

async function prefixPlanner2Settled(harness: Harness): Promise<RunInputsSnapshot> {
  const runInputs = await prefixWaiting(harness);
  const reopened = await reopenHarness(harness);
  await applyPipelineV2ReviseTaskIntervention({
    pipeline: harness.pipeline,
    runRoot: harness.dirs.runRoot,
    sink: reopened as never,
    runId: RUN_ID,
    waitIndex: 1,
    taskId: "task-a",
    taskBody: "Body A revised",
  });
  harness.recording = reopened;
  await runAgentActivation(harness, runInputs, [], "planner2", 3, {
    commitTransition: false,
    outputs: { plan2: JSON.stringify(PROPOSAL_REPLAN_POINTER) },
  });
  return runInputs;
}

async function prefixPlanner2PlanAccepted(harness: Harness): Promise<RunInputsSnapshot> {
  const runInputs = await prefixPlanner2Settled(harness);
  await acceptPipelineV2PlanningRunPlan({
    pipeline: harness.pipeline,
    runRoot: harness.dirs.runRoot,
    sink: harness.recording as never,
  });
  return runInputs;
}

async function prefixReplanWithProposal(harness: Harness, proposal: unknown): Promise<void> {
  const runInputs = await prefixCreateRun(harness);
  const accepted = await prefixStageEntry(harness, runInputs, PROPOSAL_MULTI);
  await runAgentActivation(harness, runInputs, accepted, "dev_entry", 2, { commitTransition: false });
  const reopened = await reopenHarness(harness);
  const waiting = await resumePipelineV2Run({
    pipeline: harness.pipeline,
    runId: RUN_ID,
    runRoot: harness.dirs.runRoot,
    sink: reopened as never,
    runtime: fakeRuntime().runtime,
  }, NEUTRAL_CONTROL);
  if (waiting.ok || !("waiting" in waiting) || waiting.waiting !== true) {
    throw new Error(`expected the multi-stage waiting suspension, got ${JSON.stringify(waiting)}`);
  }
  await applyPipelineV2ReviseTaskIntervention({
    pipeline: harness.pipeline,
    runRoot: harness.dirs.runRoot,
    sink: reopened as never,
    runId: RUN_ID,
    waitIndex: 1,
    taskId: "task-a",
    taskBody: "Body A revised",
  });
  harness.recording = reopened;
  await runAgentActivation(harness, runInputs, [], "planner2", 3, {
    commitTransition: false,
    outputs: { plan2: JSON.stringify(proposal) },
  });
  await acceptPipelineV2PlanningRunPlan({
    pipeline: harness.pipeline,
    runRoot: harness.dirs.runRoot,
    sink: harness.recording as never,
  });
}

async function prefixReorderedReplanPlanAccepted(harness: Harness): Promise<void> {
  await prefixReplanWithProposal(harness, PROPOSAL_R2_REORDERED);
}

async function prefixSecondCyclePlanningSettled(
  harness: Harness,
  mode: "manual" | "automatic",
  plan3Proposal: unknown = PROPOSAL_REPLAN_POINTER,
): Promise<RunInputsSnapshot> {
  const runInputs = await prefixPlanner2PlanAccepted(harness);
  const fake = fakeRuntime();
  const options = {
    pipeline: harness.pipeline,
    runRoot: harness.dirs.runRoot,
    sink: harness.recording as never,
    runtime: fake.runtime,
    control: NEUTRAL_CONTROL,
  };
  const continued = mode === "manual"
    ? await resumePipelineV2RunAfterPlanningRunPlanHandoff({
        ...options,
        stageId: "stage-1",
        initialBudget: 2,
      })
    : await applyPipelineV2PlanReadyContinuation(options);
  if (continued.ok || !("waiting" in continued) || continued.waiting !== true) {
    throw new Error(`expected wait 2 after ${mode} continuation, got ${JSON.stringify(continued)}`);
  }
  const reopened = await reopenHarness(harness);
  await applyPipelineV2ReviseTaskIntervention({
    pipeline: harness.pipeline,
    runRoot: harness.dirs.runRoot,
    sink: reopened as never,
    runId: RUN_ID,
    waitIndex: 2,
    taskId: "task-a",
    taskBody: "Body A second revision",
  });
  harness.recording = reopened;
  await runAgentActivation(harness, runInputs, [], "planner2", 5, {
    commitTransition: false,
    outputs: { plan2: JSON.stringify(plan3Proposal) },
  });
  return runInputs;
}

// --- the proof matrix -------------------------------------------------------

test("A: the ordinary resumable boundary inspects as resumable with the cursor binding", async () => {
  const harness = await setupHarness(controlPipelineYaml(false), "insp-a");
  try {
    const runInputs = await prefixCreateRun(harness);
    await runAgentActivation(harness, runInputs, [], "coder", 1);
    const durable = await readDurableState(harness);
    const { before, after, outcome } = await inspectRun(harness);
    const report = expectReport(outcome);
    expect(report.schemaVersion).toBe(1);
    expect(report.exitCode).toBe(0);
    expect(report.status).toBe("running");
    expect(report.revision).toBe(durable.revision);
    expect(report.runId).toBe(RUN_ID);
    expect(report.runRoot).toBe(harness.dirs.runRoot);
    expect(report.boundary).toEqual({ kind: "resumable", stateId: "check", transitionCount: 1 });
    expect(report.outputs).toEqual([]);
    expect(Object.keys(report).sort()).toEqual([
      "boundary", "exitCode", "ok", "outputs", "revision", "runId", "runRoot", "schemaVersion", "status",
    ]);
    expect(before).toBe(after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("B: the initial plan-ready boundary with the trusted auto policy reports the resume continuation", async () => {
  const harness = await setupHarness(stageToDoneYaml(true), "insp-b");
  try {
    const runInputs = await prefixCreateRun(harness);
    await runAgentActivation(harness, runInputs, [], "architect", 1, {
      commitTransition: false,
      outputs: { plan: JSON.stringify(PROPOSAL_R1) },
    });
    const { before, after, outcome } = await inspectRun(harness);
    const report = expectReport(outcome);
    expect(report.status).toBe("running");
    expect(report.boundary).toEqual({ kind: "plan_ready", planningExecutionIndex: 1, continuation: "resume" });
    expect(before).toBe(after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("C: the policy-less plan-ready boundary keeps the manual resume_plan continuation", async () => {
  const harness = await setupHarness(controlPipelineYaml(false), "insp-c");
  try {
    const runInputs = await prefixCreateRun(harness);
    await runAgentActivation(harness, runInputs, [], "coder", 1, { commitTransition: false });
    const { before, after, outcome } = await inspectRun(harness);
    const report = expectReport(outcome);
    expect(report.boundary).toEqual({ kind: "plan_ready", planningExecutionIndex: 1, continuation: "resume_plan" });
    expect(before).toBe(after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("D: the replanned plan-ready boundary after a revise cycle reports plan_ready", async () => {
  const harness = await setupHarness(PIPELINE_STAGE_TO_PLANNING, "insp-d");
  try {
    const runInputs = await prefixWaiting(harness);
    const reopened = await reopenHarness(harness);
    await applyPipelineV2ReviseTaskIntervention({
      pipeline: harness.pipeline,
      runRoot: harness.dirs.runRoot,
      sink: reopened as never,
      runId: RUN_ID,
      waitIndex: 1,
      taskId: "task-a",
      taskBody: "Body A revised",
    });
    const state = reopened.snapshot as PipelineV2RunState;
    expect(state.status).toBe("active");
    expect(state.cursor.current_state).toBe("planner2");
    // the planner2 activation must dispatch through the reopened sink: the
    // original harness sink's in-memory snapshot is stale after the restart
    harness.recording = reopened;
    await runAgentActivation(harness, runInputs, [], "planner2", 3, {
      commitTransition: false,
      outputs: { plan2: JSON.stringify(PROPOSAL_R1) },
    });
    const { before, after, outcome } = await inspectRun(harness);
    const report = expectReport(outcome);
    expect(report.status).toBe("running");
    expect(report.boundary).toEqual({ kind: "plan_ready", planningExecutionIndex: 3, continuation: "resume_plan" });
    expect(before).toBe(after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("E: the waiting run exposes the open wait record with verbatim action order", async () => {
  const harness = await setupHarness(PIPELINE_STAGE_TO_PLANNING, "insp-e");
  try {
    await prefixWaiting(harness);
    const { before, after, outcome } = await inspectRun(harness);
    const report = expectReport(outcome);
    expect(report.status).toBe("waiting");
    expect(report.boundary).toEqual({
      kind: "waiting",
      waitIndex: 1,
      reason: "stage_iteration_completed",
      actions: [
        { id: "continue_stage", to: "dev_entry" },
        { id: "revise_task", to: "planner2" },
      ],
    });
    expect(report.outputs).toEqual([]);
    expect(before).toBe(after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("F: genuinely in-flight executions are the only in_flight boundary", async () => {
  const phases: Array<{ prefix: string; phases: number; phase: string; sessions: number }> = [
    { prefix: "insp-f1", phases: 1, phase: "data_prepared", sessions: 0 },
    { prefix: "insp-f2", phases: 2, phase: "execution_session_created", sessions: 0 },
    { prefix: "insp-f3", phases: 4, phase: "running", sessions: 0 },
  ];
  for (const spec of phases) {
    const harness = await setupHarness(controlPipelineYaml(false), spec.prefix);
    try {
      const runInputs = await prefixCreateRun(harness);
      await runAgentActivation(harness, runInputs, [], "coder", 1, { phases: spec.phases, commitTransition: false });
      const { before, after, outcome } = await inspectRun(harness);
      const report = expectReport(outcome);
      expect(report.status).toBe("running");
      expect(report.boundary).toEqual({
        kind: "in_flight",
        executionIndex: 1,
        stateId: "coder",
        executionRole: "planning",
        phase: spec.phase,
      });
      expect(before).toBe(after);
    } finally {
      await rm(harness.dirs.root, { recursive: true, force: true });
    }
  }
});

test("G: settled stage and control executions awaiting their transition are resumable, never in-flight", async () => {
  const stage = await setupHarness(stageToDoneYaml(false), "insp-g-stage");
  try {
    const runInputs = await prefixCreateRun(stage);
    const accepted = await prefixStageEntry(stage, runInputs);
    await runAgentActivation(stage, runInputs, accepted, "dev_entry", 2, { commitTransition: false });
    const { before, after, outcome } = await inspectRun(stage);
    const report = expectReport(outcome);
    expect(report.boundary).toEqual({ kind: "resumable", stateId: "dev_entry", transitionCount: 1 });
    expect(report.status).toBe("running");
    expect(before).toBe(after);
  } finally {
    await rm(stage.dirs.root, { recursive: true, force: true });
  }

  const control = await setupHarness(controlPipelineYaml(false), "insp-g-control", { facts: FACTS_ALPHA });
  try {
    const runInputs = await prefixCreateRun(control);
    const accepted = await runAgentActivation(control, runInputs, [], "coder", 1);
    await runDecisionActivation(control, runInputs, accepted, "check", 2, { commitTransition: false });
    const { before, after, outcome } = await inspectRun(control);
    const report = expectReport(outcome);
    expect(report.boundary).toEqual({ kind: "resumable", stateId: "check", transitionCount: 1 });
    expect(before).toBe(after);
  } finally {
    await rm(control.dirs.root, { recursive: true, force: true });
  }
});

test("H: a durably failed execution awaiting finalization is resumable", async () => {
  const harness = await setupHarness(controlPipelineYaml(false), "insp-h");
  try {
    await prefixCreateRun(harness);
    await harness.recording.dispatch({
      kind: "start_agent_execution",
      stateId: "coder",
      profile: "coder",
      ...startRoleArgs(harness.pipeline, "coder", harness.recording.snapshot),
    } as never);
    for (const command of [
      { kind: "agent_data_prepared" },
      { kind: "agent_execution_session_created", sessionId: "exec-1" },
      { kind: "agent_tool_session_created", sessionId: "tool-1" },
      { kind: "agent_running" },
      { kind: "agent_failed", reason: "worker_failed", sessionCleanup: { execution: "completed", tool: "completed" }, workerLog: { status: "unavailable" }  },
    ]) {
      await harness.recording.dispatch(command as never);
    }
    const { before, after, outcome } = await inspectRun(harness);
    const report = expectReport(outcome);
    expect(report.boundary).toEqual({ kind: "resumable", stateId: "coder", transitionCount: 0 });
    expect(report.status).toBe("running");
    expect(before).toBe(after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("I: every incomplete terminal lifecycle window is resumable", async () => {
  const buildT = async (prefix: string, stage: "t0" | "t1" | "t2" | "t3") => {
    const harness = await setupHarness(controlPipelineYaml(true), prefix, { facts: FACTS_ALPHA });
    const runInputs = await prefixCreateRun(harness);
    const accepted = await runAgentActivation(harness, runInputs, [], "coder", 1, {
      outputs: { report: JSON.stringify({ ok: true }) },
    });
    await runDecisionActivation(harness, runInputs, accepted, "check", 2);
    if (stage !== "t0") {
      await harness.recording.dispatch({ kind: "terminal_reached", terminalStateId: "done", terminalResult: "success" } as never);
    }
    if (stage === "t2" || stage === "t3") {
      const crashed = await collectRunOutputs(harness.pipeline, runInputs, accepted);
      if (stage === "t3") {
        await harness.recording.dispatch({
          kind: "run_outputs_published",
          outputs: crashed.outputs.map((entry) =>
            entry.present
              ? { id: entry.id, type: entry.type, required: entry.required, present: true, digest: entry.digest }
              : { id: entry.id, type: entry.type, required: entry.required, present: false },
          ),
        } as never);
      }
    }
    return harness;
  };
  for (const stage of ["t0", "t1", "t2", "t3"] as const) {
    const harness = await buildT(`insp-i-${stage}`, stage);
    try {
      const { before, after, outcome } = await inspectRun(harness);
      const report = expectReport(outcome);
      expect(report.boundary).toEqual({ kind: "resumable", stateId: "done", transitionCount: 2 });
      expect(report.status).toBe("running");
      // only the durable record projects outputs: the crashed t2 publication
      // has no durable record yet, so its files are invisible to the projection
      if (stage === "t3") {
        expect(report.outputs).toHaveLength(1);
        expect(report.outputs[0]?.present).toBe(true);
      } else {
        expect(report.outputs).toEqual([]);
      }
      expect(before).toBe(after);
    } finally {
      await rm(harness.dirs.root, { recursive: true, force: true });
    }
  }
});

test("J: a succeeded run with a present required output carries the digest projection", async () => {
  const harness = await setupHarness(controlPipelineYaml(true), "insp-j", { facts: FACTS_ALPHA });
  try {
    const runInputs = await prefixCreateRun(harness);
    const accepted = await runAgentActivation(harness, runInputs, [], "coder", 1, {
      outputs: { report: JSON.stringify({ ok: true }) },
    });
    await runDecisionActivation(harness, runInputs, accepted, "check", 2);
    await harness.recording.dispatch({ kind: "terminal_reached", terminalStateId: "done", terminalResult: "success" } as never);
    const published = await collectRunOutputs(harness.pipeline, runInputs, accepted);
    await harness.recording.dispatch({
      kind: "run_outputs_published",
      outputs: published.outputs.map((entry) =>
        entry.present
          ? { id: entry.id, type: entry.type, required: entry.required, present: true, digest: entry.digest }
          : { id: entry.id, type: entry.type, required: entry.required, present: false },
      ),
    } as never);
    await harness.recording.dispatch({ kind: "run_succeeded" } as never);
    const { before, after, outcome } = await inspectRun(harness);
    const report = expectReport(outcome);
    expect(report.exitCode).toBe(0);
    expect(report.status).toBe("succeeded");
    expect(report.boundary).toEqual({ kind: "succeeded", terminalStateId: "done" });
    expect(report.outputs).toHaveLength(1);
    const output = report.outputs[0];
    expect(output?.present).toBe(true);
    if (output?.present === true) {
      expect(Object.keys(output).sort()).toEqual(["digest", "id", "present", "required", "type"]);
      expect(output.id).toBe("report");
      expect(output.type).toBe("json");
      expect(output.required).toBe(true);
      expect(output.digest).toMatch(/^[0-9a-f]{64}$/);
    }
    expect(before).toBe(after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("K: a succeeded run with an absent optional output projects it without a digest", async () => {
  const harness = await setupHarness(optionalOutputPipelineYaml(), "insp-k", { facts: FACTS_ALPHA });
  try {
    const runInputs = await prefixCreateRun(harness);
    const accepted = await runAgentActivation(harness, runInputs, [], "coder", 1, {
      outputs: { report: JSON.stringify({ ok: true }) },
    });
    await runDecisionActivation(harness, runInputs, accepted, "check", 2);
    await harness.recording.dispatch({ kind: "terminal_reached", terminalStateId: "done", terminalResult: "success" } as never);
    const published = await collectRunOutputs(harness.pipeline, runInputs, accepted);
    await harness.recording.dispatch({
      kind: "run_outputs_published",
      outputs: published.outputs.map((entry) =>
        entry.present
          ? { id: entry.id, type: entry.type, required: entry.required, present: true, digest: entry.digest }
          : { id: entry.id, type: entry.type, required: entry.required, present: false },
      ),
    } as never);
    await harness.recording.dispatch({ kind: "run_succeeded" } as never);
    const { outcome } = await inspectRun(harness);
    const report = expectReport(outcome);
    expect(report.status).toBe("succeeded");
    expect(report.outputs).toHaveLength(2);
    const [first, second] = report.outputs;
    expect(first?.present).toBe(true);
    if (first?.present === true) {
      expect(Object.keys(first).sort()).toEqual(["digest", "id", "present", "required", "type"]);
    }
    expect(second).toEqual({ id: "extra", type: "json", required: false, present: false });
    expect(Object.keys(second as Record<string, unknown>).sort()).toEqual(["id", "present", "required", "type"]);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("L: a finalized failed run inspects successfully with the failed boundary", async () => {
  const harness = await setupHarness(controlPipelineYaml(false), "insp-l");
  try {
    await prefixCreateRun(harness);
    await harness.recording.dispatch({
      kind: "start_agent_execution",
      stateId: "coder",
      profile: "coder",
      ...startRoleArgs(harness.pipeline, "coder", harness.recording.snapshot),
    } as never);
    for (const command of [
      { kind: "agent_data_prepared" },
      { kind: "agent_execution_session_created", sessionId: "exec-1" },
      { kind: "agent_tool_session_created", sessionId: "tool-1" },
      { kind: "agent_running" },
      { kind: "agent_failed", reason: "worker_failed", sessionCleanup: { execution: "completed", tool: "completed" }, workerLog: { status: "unavailable" }  },
    ]) {
      await harness.recording.dispatch(command as never);
    }
    const reopened = await reopenHarness(harness);
    const result = await resumePipelineV2Run({
      pipeline: harness.pipeline,
      runId: RUN_ID,
      runRoot: harness.dirs.runRoot,
      sink: reopened as never,
      runtime: fakeRuntime().runtime,
    }, NEUTRAL_CONTROL);
    expect(result.ok).toBe(false);
    const { before, after, outcome } = await inspectRun(harness);
    const report = expectReport(outcome);
    expect(report.exitCode).toBe(0);
    expect(report.status).toBe("failed");
    expect(report.boundary).toEqual({ kind: "failed", reason: "worker_failed" });
    expect(before).toBe(after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("M: the entry-terminal pipeline with zero executions is resumable at the entry terminal", async () => {
  const harness = await setupHarness(PIPELINE_ENTRY_TERMINAL, "insp-m");
  try {
    await prefixCreateRun(harness);
    const { before, after, outcome } = await inspectRun(harness);
    const report = expectReport(outcome);
    expect(report.boundary).toEqual({ kind: "resumable", stateId: "done", transitionCount: 0 });
    expect(report.outputs).toEqual([]);
    expect(before).toBe(after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("N: a missing run is run_not_found and creates nothing", async () => {
  const harness = await setupHarness(controlPipelineYaml(false), "insp-n");
  try {
    const missingRoot = join(harness.dirs.stateRoot, "pipeline-runs", "no-such-run");
    const stateRootBefore = await fingerprint(harness.dirs.stateRoot);
    const outcome = await inspectPipelineV2Run({ runId: "no-such-run", stateRoot: harness.dirs.stateRoot });
    expectFailure(outcome, "run_not_found", { runRoot: null });
    expect((outcome as { runId: string }).runId).toBe("no-such-run");
    let exists = false;
    try {
      await lstat(missingRoot);
      exists = true;
    } catch {
      exists = false;
    }
    expect(exists).toBe(false);
    expect(await fingerprint(harness.dirs.stateRoot)).toBe(stateRootBefore);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("O: a damaged state document is run_state_invalid and never repaired", async () => {
  const harness = await setupHarness(controlPipelineYaml(false), "insp-o");
  try {
    await prefixCreateRun(harness);
    const statePath = join(harness.dirs.runRoot, "state.json");
    const good = await readFile(statePath, "utf8");

    // garbage bytes
    await writeFile(statePath, "this is not json at all");
    const garbage = await inspectRun(harness);
    expectFailure(garbage.outcome, "run_state_invalid", { runRoot: harness.dirs.runRoot });
    expect(garbage.before).toBe(garbage.after);

    // valid JSON of the wrong shape
    await writeFile(statePath, JSON.stringify({ hello: "world" }));
    const wrongShape = await inspectRun(harness);
    expectFailure(wrongShape.outcome, "run_state_invalid", { runRoot: harness.dirs.runRoot });

    // the state document removed entirely
    await rm(statePath);
    const missing = await inspectRun(harness);
    expectFailure(missing.outcome, "run_state_invalid", { runRoot: harness.dirs.runRoot });

    // the honest document still inspects fine afterwards (nothing was repaired or rewritten)
    await writeFile(statePath, good);
    const restored = await inspectRun(harness);
    expectReport(restored.outcome);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("P: a bundle changed after the run is a pipeline_mismatch, never a mutation", async () => {
  const harness = await setupHarness(controlPipelineYaml(false), "insp-p");
  try {
    const runInputs = await prefixCreateRun(harness);
    await runAgentActivation(harness, runInputs, [], "coder", 1);
    await writeFile(join(harness.dirs.bundle, "prompts", "coder.md"), "CHANGED-CONTENT\n");
    const { before, after, outcome } = await inspectRun(harness);
    expectFailure(outcome, "pipeline_mismatch", { runRoot: harness.dirs.runRoot });
    expect(before).toBe(after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("Q1: a modified accepted output at the ordinary boundary is artifact_modified", async () => {
  const harness = await setupHarness(controlPipelineYaml(false), "insp-q1");
  try {
    const runInputs = await prefixCreateRun(harness);
    await runAgentActivation(harness, runInputs, [], "coder", 1);
    await writeFile(join(harness.dirs.runRoot, "activations", "1-coder", "data", "outputs", "plan"), "TAMPERED");
    const { before, after, outcome } = await inspectRun(harness);
    expectFailure(outcome, "artifact_modified", { runRoot: harness.dirs.runRoot });
    expect(before).toBe(after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("Q2: a modified accepted output at the plan-ready boundary is artifact_modified", async () => {
  const harness = await setupHarness(controlPipelineYaml(false), "insp-q2");
  try {
    const runInputs = await prefixCreateRun(harness);
    await runAgentActivation(harness, runInputs, [], "coder", 1, { commitTransition: false });
    await writeFile(join(harness.dirs.runRoot, "activations", "1-coder", "data", "outputs", "plan"), "TAMPERED");
    const { before, after, outcome } = await inspectRun(harness);
    expectFailure(outcome, "artifact_modified", { runRoot: harness.dirs.runRoot });
    expect(before).toBe(after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("Q3: a modified published artifact at the terminal window is artifact_modified; the recovery detects it too", async () => {
  const harness = await setupHarness(controlPipelineYaml(true), "insp-q3", { facts: FACTS_ALPHA });
  try {
    const runInputs = await prefixCreateRun(harness);
    const accepted = await runAgentActivation(harness, runInputs, [], "coder", 1, {
      outputs: { report: JSON.stringify({ ok: true }) },
    });
    await runDecisionActivation(harness, runInputs, accepted, "check", 2);
    await harness.recording.dispatch({ kind: "terminal_reached", terminalStateId: "done", terminalResult: "success" } as never);
    await collectRunOutputs(harness.pipeline, runInputs, accepted);
    await writeFile(join(harness.dirs.runRoot, "outputs", "report"), "TAMPERED");
    const { before, after, outcome } = await inspectRun(harness);
    expectFailure(outcome, "artifact_modified", { runRoot: harness.dirs.runRoot });
    expect(before).toBe(after);
    // the corresponding recovery verification detects the same damage at
    // the mutating step: the adoption refuses and the run finalizes failed
    const reopened = await reopenHarness(harness);
    const result = await resumePipelineV2Run({
      pipeline: harness.pipeline,
      runId: RUN_ID,
      runRoot: harness.dirs.runRoot,
      sink: reopened as never,
      runtime: fakeRuntime().runtime,
    }, NEUTRAL_CONTROL);
    expect(result.ok).toBe(false);
    if (result.ok || "waiting" in result || "planReady" in result || ("refused" in result && result.refused)) {
      throw new Error(`expected an ordinary failure, got ${JSON.stringify(result)}`);
    }
    expect(result.reason).toBe("run_output_invalid");
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

// --- defensive battery ------------------------------------------------------

test("the projection is deep-frozen and deterministic across repeated inspects", async () => {
  const harness = await setupHarness(PIPELINE_STAGE_TO_PLANNING, "insp-def-freeze");
  try {
    await prefixWaiting(harness);
    const first = await inspectPipelineV2Run({ runId: RUN_ID, stateRoot: harness.dirs.stateRoot });
    const second = await inspectPipelineV2Run({ runId: RUN_ID, stateRoot: harness.dirs.stateRoot });
    expectReport(first);
    expectReport(second);
    expect(JSON.stringify(second)).toBe(JSON.stringify(first));
    expect(Object.isFrozen(first)).toBe(true);
    const report = first as Extract<PipelineV2InspectOutcome, { ok: true }>;
    expect(Object.isFrozen(report.boundary)).toBe(true);
    expect(Object.isFrozen(report.outputs)).toBe(true);
    const boundary = report.boundary as Record<string, unknown>;
    expect(Object.isFrozen(boundary.actions)).toBe(true);
    for (const action of boundary.actions as unknown[]) {
      expect(Object.isFrozen(action)).toBe(true);
    }
    expect(Object.isFrozen(report)).toBe(true);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("the failure document is frozen and carries only its exact five keys", async () => {
  const harness = await setupHarness(controlPipelineYaml(false), "insp-def-failure");
  try {
    // the harness created no state document for this run id: a missing run
    const outcome = await inspectPipelineV2Run({ runId: "absent-run", stateRoot: harness.dirs.stateRoot });
    expectFailure(outcome, "run_not_found", { runRoot: null });
    expect(Object.isFrozen(outcome)).toBe(true);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("the contract fields of the options object are read exactly once in order; extras never", async () => {
  const harness = await setupHarness(controlPipelineYaml(false), "insp-def-proxy");
  try {
    await prefixCreateRun(harness);
    const reads: string[] = [];
    const options = new Proxy({} as Record<string, unknown>, {
      get(target, prop) {
        if (prop === "runId") {
          reads.push("runId");
          return RUN_ID;
        }
        if (prop === "stateRoot") {
          reads.push("stateRoot");
          return harness.dirs.stateRoot;
        }
        if (prop === "extra") {
          reads.push("extra");
          return "hostile";
        }
        return Reflect.get(target, prop, target);
      },
    });
    const outcome = await inspectPipelineV2Run(options as never);
    expectReport(outcome);
    expect(reads).toEqual(["runId", "stateRoot"]);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("an invalid run id is never echoed and a non-absolute state root is invalid_options", async () => {
  const bad = await inspectPipelineV2Run({ runId: "../escape", stateRoot: "/tmp" });
  expectFailure(bad, "invalid_options", { runRoot: null });
  expect((bad as { runId: string }).runId).toBe("");

  const relative = await inspectPipelineV2Run({ runId: "valid-id", stateRoot: "relative/path" });
  expectFailure(relative, "invalid_options", { runRoot: null });
  expect((relative as { runId: string }).runId).toBe("valid-id");
});

test("the restores inspect delegates to reject forged pipelines with zero state traps", async () => {
  const harness = await setupHarness(controlPipelineYaml(false), "insp-def-provenance");
  try {
    const runInputs = await prefixCreateRun(harness);
    await runAgentActivation(harness, runInputs, [], "coder", 1, { commitTransition: false });
    const durable = await readDurableState(harness);
    let stateTraps = 0;
    const stateProxy = new Proxy(durable as unknown as Record<string, unknown>, {
      get(target, prop) {
        stateTraps += 1;
        return Reflect.get(target, prop, target);
      },
    });
    const cloned = structuredClone(harness.pipeline) as unknown as ResolvedPipelineV2;
    let planningError: unknown = null;
    try {
      await restorePipelineV2PlanningAcceptanceContext(cloned, stateProxy as never, harness.dirs.runRoot);
    } catch (cause) {
      planningError = cause;
    }
    expect(planningError).toBeInstanceOf(Error);
    expect((planningError as Error).message).toContain("hand-built objects, casts, clones and Proxies are rejected");
    expect(stateTraps).toBe(0);

    let runtimeError: unknown = null;
    try {
      await restorePipelineV2RuntimeContext(cloned, durable, harness.dirs.runRoot);
    } catch (cause) {
      runtimeError = cause;
    }
    expect(runtimeError).toBeInstanceOf(Error);
    expect((runtimeError as Error).message).toContain("hand-built objects, casts, clones and Proxies are rejected");
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("export surface: exactly the inspect module's public runtime names", async () => {
  const mod = await import("../src/pipeline_v2_inspect.ts");
  expect(Object.keys(mod).sort()).toEqual([
    "inspectPipelineV2Run",
    "loadDurablePipelineV2Run",
  ]);
});

test("source scan: one classifier call, read-only store load only, no sink/dispatch/reducer/publisher/runtime/launcher imports", async () => {
  const source = await readFile(new URL("../src/pipeline_v2_inspect.ts", import.meta.url), "utf8");
  // exactly one authoritative recovery classifier call
  const classifierUses = source.split("classifyPipelineV2ResumeRecovery(").length - 1;
  expect(classifierUses).toBe(1);
  // the single shared published-tree verifier is used by both inspect faces
  expect(source.includes("verifyPublishedRunOutputs(")).toBe(true);
  expect(source.includes("verifyPublishedRunOutputsAgainstRecord(")).toBe(true);
  // no mutable sink, no reducer dispatch, no publisher, no runtime adapter,
  // no Launcher/Docker Helper machinery (the verifier faces from the
  // runtime module are the one sanctioned import)
  for (const banned of [
    "pipeline_v2_state_sink",
    "reducePipelineV2RunCommand",
    "pipeline_v2_wait_store",
    "pipeline_v2_run_plan_candidate",
    "pipeline_v2_docker_runtime",
    "launcher.ts",
    "docker_helper",
    ".dispatch(",
    "createExecutionSession",
    "createToolSession",
    "openChildSession",
    "collectRunOutputs",
    "collectOrAdoptRunOutputs",
  ]) {
    expect(source.includes(banned)).toBe(false);
  }
  // the only store usage is the read-only load
  expect(source.includes("new PipelineV2RunStateStore(")).toBe(true);
  expect(source.includes(".load()")).toBe(true);
  expect(source.includes(".create(")).toBe(false);
  expect(source.includes(".commit(")).toBe(false);
  // no mutation primitives anywhere in the module
  for (const mutation of ["rename", "unlink", "chmod", "mkdir", "writeFile", "rmdir"]) {
    expect(source.includes(mutation)).toBe(false);
  }
});

test("the runtime module keeps one published-tree verifier shared by the adoption and the inspect", async () => {
  const source = await readFile(new URL("../src/pipeline_v2_runtime.ts", import.meta.url), "utf8");
  // exactly one defect classification and one tree verification body
  expect(source.split("new PipelineV2RunOutputTreeDefectError(").length - 1).toBeGreaterThan(0);
  expect(source.split("async function verifyPublishedRunOutputsTree(").length - 1).toBe(1);
  // the adoption consumes the verifier: no second inline per-output check loop
  const adoptStart = source.indexOf("async function adoptPublishedRunOutputs(");
  const adoptEnd = source.indexOf("/**\n * Compatibility wrapper over the two-phase decision-data adapter:");
  expect(adoptStart).toBeGreaterThan(0);
  expect(adoptEnd).toBeGreaterThan(adoptStart);
  const adoptBody = source.slice(adoptStart, adoptEnd);
  expect(adoptBody).toContain("verifyPublishedRunOutputsInternal");
  expect(adoptBody).not.toContain("scanDirectoryTree");
  expect(adoptBody).not.toContain("runOutputDigestHasher");
  // one digest domain owner: the published hashing helpers stay singular
  expect(source.split("function runOutputDigestHasher(").length - 1).toBe(1);
  expect(source.split("function hashDirectoryEntry(").length - 1).toBe(1);
  // the verifier never writes: no creation, rename or removal inside it
  const verifyStart = source.indexOf("async function verifyPublishedRunOutputsTree(");
  const verifyEnd = source.indexOf("async function adoptPublishedRunOutputs(");
  const verifyBody = source.slice(verifyStart, verifyEnd);
  for (const banned of ["rename(", "mkdir(", "unlink(", "rmdir(", "writeFile", "link("]) {
    expect(verifyBody.includes(banned)).toBe(false);
  }
});

// --- published-output integrity battery -------------------------------------

function expectResumeSuccess(result: unknown): PipelineV2RunState {
  if (
    typeof result !== "object" || result === null ||
    (result as { ok?: unknown }).ok !== true
  ) {
    throw new Error(`expected a successful resume, got ${JSON.stringify(result)}`);
  }
  return (result as { state: PipelineV2RunState }).state;
}

function commandKinds(recording: RecordingSink): string[] {
  return recording.commands.map((command) => command.kind as string);
}

/** The control pipeline whose report output carries a strict JSON schema. */
function strictReportPipelineYaml(): string {
  return controlPipelineYaml(true).replace(
    `      - id: report
        type: json
        schema: schemas/loose.schema.json`,
    `      - id: report
        type: json
        schema: schemas/report.schema.json`,
  );
}

/**
 * Builds a terminal-window run with an honest publication (the T2 orphan
 * shape when `commit` is false, the T3 shape when the record is durably
 * committed) and returns the harness plus the accepted records.
 */
async function buildPublishedWindow(
  prefix: string,
  options: { commitRecord?: boolean; yaml?: string } = {},
): Promise<{ harness: Harness; outputsRoot: string }> {
  const harness = await setupHarness(options.yaml ?? controlPipelineYaml(true), prefix, { facts: FACTS_ALPHA });
  const runInputs = await prefixCreateRun(harness);
  const accepted = await runAgentActivation(harness, runInputs, [], "coder", 1, {
    outputs: { report: JSON.stringify({ ok: true }) },
  });
  await runDecisionActivation(harness, runInputs, accepted, "check", 2);
  await harness.recording.dispatch({ kind: "terminal_reached", terminalStateId: "done", terminalResult: "success" } as never);
  const published = await collectRunOutputs(harness.pipeline, runInputs, accepted);
  if (options.commitRecord !== false) {
    await harness.recording.dispatch({
      kind: "run_outputs_published",
      outputs: published.outputs.map((entry) =>
        entry.present
          ? { id: entry.id, type: entry.type, required: entry.required, present: true, digest: entry.digest }
          : { id: entry.id, type: entry.type, required: entry.required, present: false },
      ),
    } as never);
  }
  return { harness, outputsRoot: join(harness.dirs.runRoot, "outputs") };
}

test("the correct T2 orphan is resumable and the resume adoption keeps the artifact identity", async () => {
  const { harness, outputsRoot } = await buildPublishedWindow("insp-pub-t2-ok", { commitRecord: false });
  try {
    const publishedPath = join(outputsRoot, "report");
    const beforeStat = await stat(publishedPath);
    const beforeBytes = await readFile(publishedPath);
    const { before, after, outcome } = await inspectRun(harness);
    const report = expectReport(outcome);
    expect(report.boundary).toEqual({ kind: "resumable", stateId: "done", transitionCount: 2 });
    expect(report.outputs).toEqual([]);
    expect(before).toBe(after);
    // the promised resume adoption keeps inode, mode, mtime and bytes
    const reopened = await reopenHarness(harness);
    const result = await resumePipelineV2Run({
      pipeline: harness.pipeline,
      runId: RUN_ID,
      runRoot: harness.dirs.runRoot,
      sink: reopened as never,
      runtime: fakeRuntime().runtime,
    }, NEUTRAL_CONTROL);
    const state = expectResumeSuccess(result);
    expect(commandKinds(reopened)).toEqual(["run_outputs_published", "run_succeeded"]);
    const afterStat = await stat(publishedPath);
    expect(afterStat.ino).toBe(beforeStat.ino);
    expect(afterStat.mode).toBe(beforeStat.mode);
    expect(afterStat.mtimeMs).toBe(beforeStat.mtimeMs);
    expect(await readFile(publishedPath)).toEqual(beforeBytes);
    expect(state.run_outputs?.[0]?.present).toBe(true);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("a T2 orphan with modified bytes is artifact_modified", async () => {
  const { harness, outputsRoot } = await buildPublishedWindow("insp-pub-t2-mod", { commitRecord: false });
  try {
    await writeFile(join(outputsRoot, "report"), "TAMPERED");
    const { before, after, outcome } = await inspectRun(harness);
    expectFailure(outcome, "artifact_modified", { runRoot: harness.dirs.runRoot });
    expect(before).toBe(after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("a T2 orphan with a missing required artifact is artifact_missing", async () => {
  const { harness, outputsRoot } = await buildPublishedWindow("insp-pub-t2-miss", { commitRecord: false });
  try {
    await rm(join(outputsRoot, "report"));
    const { before, after, outcome } = await inspectRun(harness);
    expectFailure(outcome, "artifact_missing", { runRoot: harness.dirs.runRoot });
    expect(before).toBe(after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("a T2 orphan with an extra undeclared entry is artifact_modified", async () => {
  const { harness, outputsRoot } = await buildPublishedWindow("insp-pub-t2-extra", { commitRecord: false });
  try {
    await writeFile(join(outputsRoot, "smuggled"), "extra");
    const { before, after, outcome } = await inspectRun(harness);
    expectFailure(outcome, "artifact_modified", { runRoot: harness.dirs.runRoot });
    expect(before).toBe(after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("a T3 record with modified bytes is artifact_modified", async () => {
  const { harness, outputsRoot } = await buildPublishedWindow("insp-pub-t3-mod");
  try {
    await writeFile(join(outputsRoot, "report"), "TAMPERED");
    const { before, after, outcome } = await inspectRun(harness);
    expectFailure(outcome, "artifact_modified", { runRoot: harness.dirs.runRoot });
    expect(before).toBe(after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("a T3 record with a missing durably-present artifact is artifact_missing", async () => {
  const { harness, outputsRoot } = await buildPublishedWindow("insp-pub-t3-miss");
  try {
    await rm(join(outputsRoot, "report"));
    const { before, after, outcome } = await inspectRun(harness);
    expectFailure(outcome, "artifact_missing", { runRoot: harness.dirs.runRoot });
    expect(before).toBe(after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("a finalized succeeded run with modified bytes is artifact_modified", async () => {
  const { harness, outputsRoot } = await buildPublishedWindow("insp-pub-fin-mod");
  try {
    await harness.recording.dispatch({ kind: "run_succeeded" } as never);
    await writeFile(join(outputsRoot, "report"), "TAMPERED");
    const { before, after, outcome } = await inspectRun(harness);
    expectFailure(outcome, "artifact_modified", { runRoot: harness.dirs.runRoot });
    expect(before).toBe(after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("a finalized succeeded run with a missing durably-present artifact is artifact_missing", async () => {
  const { harness, outputsRoot } = await buildPublishedWindow("insp-pub-fin-miss");
  try {
    await harness.recording.dispatch({ kind: "run_succeeded" } as never);
    await rm(join(outputsRoot, "report"));
    const { before, after, outcome } = await inspectRun(harness);
    expectFailure(outcome, "artifact_missing", { runRoot: harness.dirs.runRoot });
    expect(before).toBe(after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("a finalized succeeded run with an intact publication keeps the succeeded projection", async () => {
  const { harness, outputsRoot } = await buildPublishedWindow("insp-pub-fin-ok");
  try {
    await harness.recording.dispatch({ kind: "run_succeeded" } as never);
    const { before, after, outcome } = await inspectRun(harness);
    const report = expectReport(outcome);
    expect(report.status).toBe("succeeded");
    expect(report.boundary).toEqual({ kind: "succeeded", terminalStateId: "done" });
    expect(report.outputs).toHaveLength(1);
    expect(report.outputs[0]?.present).toBe(true);
    expect(before).toBe(after);
    void outputsRoot;
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("a symlinked published artifact is artifact_modified", async () => {
  const { harness, outputsRoot } = await buildPublishedWindow("insp-pub-symlink");
  try {
    await rm(join(outputsRoot, "report"));
    await writeFile(join(harness.dirs.root, "outside-target"), "elsewhere");
    await symlink(join(harness.dirs.root, "outside-target"), join(outputsRoot, "report"));
    const { before, after, outcome } = await inspectRun(harness);
    expectFailure(outcome, "artifact_modified", { runRoot: harness.dirs.runRoot });
    expect(before).toBe(after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("a malformed published JSON artifact is artifact_modified", async () => {
  const { harness, outputsRoot } = await buildPublishedWindow("insp-pub-badjson");
  try {
    await writeFile(join(outputsRoot, "report"), "{not json");
    const { before, after, outcome } = await inspectRun(harness);
    expectFailure(outcome, "artifact_modified", { runRoot: harness.dirs.runRoot });
    expect(before).toBe(after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("a schema-violating published JSON artifact is artifact_modified", async () => {
  const dirs = await makeDirs("insp-pub-schema");
  try {
    const strictYaml = strictReportPipelineYaml();
    await writeBundle(dirs, strictYaml, { facts: FACTS_ALPHA });
    await writeFile(
      join(dirs.bundle, "schemas", "report.schema.json"),
      JSON.stringify({ type: "object", properties: { ok: { type: "boolean" } }, required: ["ok"], additionalProperties: false }),
    );
    const pipeline = await loadPipelineV2(dirs.bundle);
    resetClock();
    const sink = new PipelineV2RunStateSink({ stateRoot: dirs.stateRoot, runId: RUN_ID, now: nextTick });
    const harness: Harness = { dirs, pipeline, recording: new RecordingSink(sink) };
    const runInputs = await prefixCreateRun(harness);
    const accepted = await runAgentActivation(harness, runInputs, [], "coder", 1, {
      outputs: { report: JSON.stringify({ ok: true }) },
    });
    await runDecisionActivation(harness, runInputs, accepted, "check", 2);
    await harness.recording.dispatch({ kind: "terminal_reached", terminalStateId: "done", terminalResult: "success" } as never);
    const published = await collectRunOutputs(harness.pipeline, runInputs, accepted);
    await harness.recording.dispatch({
      kind: "run_outputs_published",
      outputs: published.outputs.map((entry) =>
        entry.present
          ? { id: entry.id, type: entry.type, required: entry.required, present: true, digest: entry.digest }
          : { id: entry.id, type: entry.type, required: entry.required, present: false },
      ),
    } as never);
    await harness.recording.dispatch({ kind: "run_succeeded" } as never);
    // schema-valid at publication, violating after a post-publication change
    await writeFile(join(harness.dirs.runRoot, "outputs", "report"), JSON.stringify({ ok: "nope" }));
    const { before, after, outcome } = await inspectRun(harness);
    expectFailure(outcome, "artifact_modified", { runRoot: harness.dirs.runRoot });
    expect(before).toBe(after);
  } finally {
    await rm(dirs.root, { recursive: true, force: true });
  }
});

test("the repeated inspect over a damaged publication returns byte-identical errors", async () => {
  const { harness, outputsRoot } = await buildPublishedWindow("insp-pub-repeat");
  try {
    await writeFile(join(outputsRoot, "report"), "TAMPERED");
    const first = await inspectPipelineV2Run({ runId: RUN_ID, stateRoot: harness.dirs.stateRoot });
    const second = await inspectPipelineV2Run({ runId: RUN_ID, stateRoot: harness.dirs.stateRoot });
    expectFailure(first, "artifact_modified", { runRoot: harness.dirs.runRoot });
    expect(JSON.stringify(second)).toBe(JSON.stringify(first));
    expect(Object.isFrozen(first)).toBe(true);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

// --- schema v9 worker-log integrity verification (read-only) ----------------

const INSP_LOG_CAPTURE: WorkerLogCapture = {
  status: "captured",
  byteCount: 10,
  tailBytes: new TextEncoder().encode("worker-log"),
  truncatedDaemon: false,
  truncatedLocal: false,
};

async function prefixSettledStage(
  harness: Harness,
  options: { workerLog?: "artifact" } = {},
): Promise<void> {
  const runInputs = await prefixCreateRun(harness);
  const accepted = await prefixStageEntry(harness, runInputs);
  await runAgentActivation(harness, runInputs, accepted, "dev_entry", 2, {
    stopAfter: "accepted",
    publishCapture: options.workerLog === "artifact" ? INSP_LOG_CAPTURE : undefined,
    bindingFromArtifact: options.workerLog === "artifact",
  });
}

test("W1: a captured stage binding inspects as resumable with the artifact verified", async () => {
  const harness = await setupHarness(stageToDoneYaml(false), "insp-w1");
  try {
    await prefixSettledStage(harness, { workerLog: "artifact" });
    const { before, after, outcome } = await inspectRun(harness);
    const report = expectReport(outcome);
    expect(report.boundary).toEqual({
      kind: "in_flight",
      executionIndex: 2,
      stateId: "dev_entry",
      executionRole: "stage",
      phase: "outputs_accepted",
    });
    expect(before).toBe(after);
    // the public projection carries no worker-log fields
    expect(JSON.stringify(report)).not.toContain("worker_log");
    expect(JSON.stringify(report)).not.toContain("workerlog");
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("W2: a missing recorded artifact fails inspect as artifact_missing with zero writes", async () => {
  const harness = await setupHarness(stageToDoneYaml(false), "insp-w2");
  try {
    await prefixSettledStage(harness, { workerLog: "artifact" });
    await rm(join(harness.dirs.runRoot, "logs", "2.workerlog.json"));
    const { before, after, outcome } = await inspectRun(harness);
    expectFailure(outcome, "artifact_missing", { runRoot: harness.dirs.runRoot });
    expect(before).toBe(after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("W3: a modified artifact fails inspect as artifact_modified with zero writes", async () => {
  const harness = await setupHarness(stageToDoneYaml(false), "insp-w3");
  try {
    await prefixSettledStage(harness, { workerLog: "artifact" });
    await writeFile(join(harness.dirs.runRoot, "logs", "2.workerlog.json"), '{"damaged":true}');
    const { before, after, outcome } = await inspectRun(harness);
    expectFailure(outcome, "artifact_modified", { runRoot: harness.dirs.runRoot });
    expect(before).toBe(after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("W4: an extra logs entry fails inspect as artifact_modified with zero writes", async () => {
  const harness = await setupHarness(stageToDoneYaml(false), "insp-w4");
  try {
    await prefixSettledStage(harness, { workerLog: "artifact" });
    await writeFile(join(harness.dirs.runRoot, "logs", "99.workerlog.json"), "{}");
    const { before, after, outcome } = await inspectRun(harness);
    expectFailure(outcome, "artifact_modified", { runRoot: harness.dirs.runRoot });
    expect(before).toBe(after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("W5: an unavailable record without an artifact inspects normally", async () => {
  const harness = await setupHarness(stageToDoneYaml(false), "insp-w5");
  try {
    await prefixSettledStage(harness);
    const { before, after, outcome } = await inspectRun(harness);
    const report = expectReport(outcome);
    expect(report.boundary).toEqual({
      kind: "in_flight",
      executionIndex: 2,
      stateId: "dev_entry",
      executionRole: "stage",
      phase: "outputs_accepted",
    });
    expect(before).toBe(after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("W6: an in-flight stage execution with a published orphan stays in_flight with the artifact verified", async () => {
  const harness = await setupHarness(stageToDoneYaml(false), "insp-w6");
  try {
    const runInputs = await prefixCreateRun(harness);
    const accepted = await prefixStageEntry(harness, runInputs);
    await runAgentActivation(harness, runInputs, accepted, "dev_entry", 2, {
      stopAfter: "running",
      publishCapture: INSP_LOG_CAPTURE,
    });
    const { before, after, outcome } = await inspectRun(harness);
    const report = expectReport(outcome);
    expect(report.boundary).toEqual({
      kind: "in_flight",
      executionIndex: 2,
      stateId: "dev_entry",
      executionRole: "stage",
      phase: "running",
    });
    expect(before).toBe(after);
    // a damaged tolerated orphan still refuses typed and zero-write
    await writeFile(join(harness.dirs.runRoot, "logs", "2.workerlog.json"), '{"x":1}');
    const damaged = await inspectRun(harness);
    expectFailure(damaged.outcome, "artifact_modified", { runRoot: harness.dirs.runRoot });
    expect(damaged.before).toBe(damaged.after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("W7: a finalized succeeded run verifies its log artifacts read-only before the succeeded boundary", async () => {
  const harness = await setupHarness(stageToDoneYaml(false), "insp-w7");
  try {
    const runInputs = await prefixCreateRun(harness);
    const accepted = await prefixStageEntry(harness, runInputs);
    await runAgentActivation(harness, runInputs, accepted, "dev_entry", 2, {
      stopAfter: "accepted",
      publishCapture: INSP_LOG_CAPTURE,
      bindingFromArtifact: true,
    });
    // finish the run through the ordinary resume (cleanup + transition + terminal)
    const reopened = await reopenHarness(harness);
    const fake = fakeRuntime();
    const resumed = await resumePipelineV2Run({
      pipeline: harness.pipeline,
      runId: RUN_ID,
      runRoot: harness.dirs.runRoot,
      sink: reopened as never,
      runtime: fake.runtime,
    }, NEUTRAL_CONTROL);
    if (!resumed.ok) {
      throw new Error(`expected a successful resume, got ${JSON.stringify(resumed)}`);
    }
    // the intact artifact inspects as the succeeded boundary
    const intact = await inspectRun(harness);
    expect(expectReport(intact.outcome).boundary).toEqual({ kind: "succeeded", terminalStateId: "done" });
    expect(intact.before).toBe(intact.after);
    // a tampered artifact is the typed zero-write failure, never a false success
    await writeFile(join(harness.dirs.runRoot, "logs", "2.workerlog.json"), '{"tampered":true}');
    const damaged = await inspectRun(harness);
    expectFailure(damaged.outcome, "artifact_modified", { runRoot: harness.dirs.runRoot });
    expect(damaged.before).toBe(damaged.after);
    // the same for a missing artifact
    await rm(join(harness.dirs.runRoot, "logs", "2.workerlog.json"));
    const missing = await inspectRun(harness);
    expectFailure(missing.outcome, "artifact_missing", { runRoot: harness.dirs.runRoot });
    expect(missing.before).toBe(missing.after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});


// --- V13-B read-only generation-binding integrity ---------------------------

test("V13B-single: single-stage out-of-range generation position is pipeline_mismatch on inspect", async () => {
  const harness = await setupHarness(stageToDoneYaml(false), "insp-v13b-single");
  try {
    const runInputs = await prefixCreateRun(harness);
    await prefixStageEntry(harness, runInputs);
    await mutateGenerationPosition(harness, 0, 2);
    await expectInspectBindingFailure(harness, "single-stage out-of-range position");
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-multi: existing foreign generation position is pipeline_mismatch on inspect", async () => {
  const harness = await setupHarness(PIPELINE_STAGE_TO_PLANNING, "insp-v13b-multi");
  try {
    const runInputs = await prefixCreateRun(harness);
    await prefixStageEntry(harness, runInputs, PROPOSAL_MULTI);
    await mutateGenerationPosition(harness, 0, 2);
    await expectInspectBindingFailure(harness, "multi-stage foreign position");
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-finalized-success: finalized succeeded run refuses a mismatched open generation", async () => {
  const harness = await setupHarness(stageToDoneYaml(false), "insp-v13b-succeeded");
  try {
    await prefixStageSucceeded(harness);
    expect((await readDurableState(harness)).status).toBe("success");
    await mutateGenerationPosition(harness, 0, 2);
    await expectInspectBindingFailure(harness, "finalized succeeded mismatch");
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-finalized-failure: finalized failed run refuses a mismatched open generation", async () => {
  const harness = await setupHarness(stageToDoneYaml(false), "insp-v13b-failed");
  try {
    await prefixStageFinalizedFailure(harness);
    await mutateGenerationPosition(harness, 0, 2);
    await expectInspectBindingFailure(harness, "finalized failed mismatch");
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-transition-recovery: settled transition recovery refuses a mismatched open generation", async () => {
  const harness = await setupHarness(stageToDoneYaml(false), "insp-v13b-transition");
  try {
    const runInputs = await prefixCreateRun(harness);
    const accepted = await prefixStageEntry(harness, runInputs);
    await runAgentActivation(harness, runInputs, accepted, "dev_entry", 2, { commitTransition: false });
    await mutateGenerationPosition(harness, 0, 2);
    await expectInspectBindingFailure(harness, "transition recovery mismatch");
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-terminal-recovery: terminal recovery refuses a mismatched open generation", async () => {
  const harness = await setupHarness(stageToDoneYaml(false), "insp-v13b-terminal");
  try {
    const runInputs = await prefixCreateRun(harness);
    const accepted = await prefixStageEntry(harness, runInputs);
    await runAgentActivation(harness, runInputs, accepted, "dev_entry", 2);
    await harness.recording.dispatch({
      kind: "terminal_reached",
      terminalStateId: "done",
      terminalResult: "success",
    } as never);
    await mutateGenerationPosition(harness, 0, 2);
    await expectInspectBindingFailure(harness, "terminal recovery mismatch");
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-run-finalization: failed-execution finalization refuses a mismatched open generation", async () => {
  const harness = await setupHarness(stageToDoneYaml(false), "insp-v13b-finalize");
  try {
    const runInputs = await prefixCreateRun(harness);
    await prefixStageEntry(harness, runInputs);
    await prefixStageExecutionFailure(harness, 2);
    await mutateGenerationPosition(harness, 0, 2);
    await expectInspectBindingFailure(harness, "run-finalization mismatch");
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-in-flight: genuinely in-flight stage execution refuses a mismatched open generation", async () => {
  const harness = await setupHarness(stageToDoneYaml(false), "insp-v13b-inflight");
  try {
    const runInputs = await prefixCreateRun(harness);
    const accepted = await prefixStageEntry(harness, runInputs);
    await runAgentActivation(harness, runInputs, accepted, "dev_entry", 2, {
      phases: 4,
      commitTransition: false,
    });
    await mutateGenerationPosition(harness, 0, 2);
    await expectInspectBindingFailure(harness, "in-flight mismatch");
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-ordinary: ordinary resumable boundary refuses a mismatched open generation", async () => {
  const harness = await setupHarness(PIPELINE_STAGE_TO_PLANNING, "insp-v13b-ordinary");
  try {
    const runInputs = await prefixCreateRun(harness);
    await prefixStageEntry(harness, runInputs);
    await mutateGenerationPosition(harness, 0, 2);
    await expectInspectBindingFailure(harness, "ordinary resumable mismatch");
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-waiting: waiting boundary refuses a mismatched open generation", async () => {
  const harness = await setupHarness(PIPELINE_STAGE_TO_PLANNING, "insp-v13b-waiting");
  try {
    await prefixWaiting(harness);
    await mutateGenerationPosition(harness, 0, 2);
    await expectInspectBindingFailure(harness, "waiting mismatch");
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-plan-ready: settled planning acceptance boundary refuses a mismatched open generation", async () => {
  const harness = await setupHarness(PIPELINE_STAGE_TO_PLANNING, "insp-v13b-plan-ready");
  try {
    await prefixPlanner2Settled(harness);
    await mutateGenerationPosition(harness, 0, 2);
    await expectInspectBindingFailure(harness, "plan-ready mismatch");
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-positive: accepted replan crash boundaries inspect without comparing old generations to the latest plan", async () => {
  const harness = await setupHarness(PIPELINE_STAGE_TO_PLANNING, "insp-v13b-positive-replan");
  try {
    await prefixPlanner2PlanAccepted(harness);
    const acceptedState = await readDurableState(harness);
    expect(acceptedState.plan_revisions.map((entry) => entry.revision)).toEqual([1, 2]);
    expect(acceptedState.generations[0]).toMatchObject({
      index: 1,
      stage_id: "stage-1",
      stage_position: 1,
      plan_sha256: acceptedState.plan_revisions[0]?.sha256,
    });
    expect(acceptedState.generations[0]?.closed).toBeUndefined();

    const accepted = await inspectRun(harness);
    expect(expectReport(accepted.outcome).boundary).toEqual({
      kind: "plan_ready",
      planningExecutionIndex: 3,
      continuation: "resume_plan",
    });
    expect(accepted.before).toBe(accepted.after);

    await harness.recording.dispatch({
      kind: "stage_generation_closed",
      generationIndex: 1,
      by: "replanned",
    } as never);
    const closed = await inspectRun(harness);
    expect(expectReport(closed.outcome).boundary).toEqual({
      kind: "plan_ready",
      planningExecutionIndex: 3,
      continuation: "resume_plan",
    });
    expect(closed.before).toBe(closed.after);

    const current = await readDurableState(harness);
    const latestPlan = current.plan_revisions[current.plan_revisions.length - 1];
    if (latestPlan === undefined) throw new Error("expected the accepted replanned plan");
    await harness.recording.dispatch({
      kind: "stage_generation_opened",
      stageId: "stage-1",
      stagePosition: 1,
      templateId: "development",
      planSha256: latestPlan.sha256,
      initialBudget: 2,
      transitionCount: current.cursor.transition_count,
    } as never);
    const opened = await inspectRun(harness);
    expect(expectReport(opened.outcome).boundary).toEqual({
      kind: "plan_ready",
      planningExecutionIndex: 3,
      continuation: "resume_plan",
    });
    expect(opened.before).toBe(opened.after);

    // A historical closed generation belongs to the previous plan and is
    // never compared with the latest accepted plan.
    await mutateGenerationPosition(harness, 0, 99);
    const historical = await inspectRun(harness);
    expect(expectReport(historical.outcome).boundary).toEqual({
      kind: "plan_ready",
      planningExecutionIndex: 3,
      continuation: "resume_plan",
    });
    expect(historical.before).toBe(historical.after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-positive: no open generation skips the accepted-plan store entirely", async () => {
  const harness = await setupHarness(PIPELINE_STAGE_TO_PLANNING, "insp-v13b-no-open");
  try {
    await prefixPlanner2PlanAccepted(harness);
    await harness.recording.dispatch({
      kind: "stage_generation_closed",
      generationIndex: 1,
      by: "replanned",
    } as never);
    await rm(join(harness.dirs.runRoot, "run-plan", "plans", "2.json"));
    const { before, after, outcome } = await inspectRun(harness);
    expect(expectReport(outcome).boundary).toEqual({
      kind: "plan_ready",
      planningExecutionIndex: 3,
      continuation: "resume_plan",
    });
    expect(before).toBe(after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-artifacts: missing accepted-plan manifest preserves artifact_missing", async () => {
  const harness = await setupHarness(stageToDoneYaml(false), "insp-v13b-art-missing-plan");
  try {
    const runInputs = await prefixCreateRun(harness);
    await prefixStageEntry(harness, runInputs);
    await rm(join(harness.dirs.runRoot, "run-plan", "plans", "1.json"));
    await expectInspectBindingFailure(harness, "missing plan manifest", "artifact_missing");
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-artifacts: damaged accepted-plan manifest preserves artifact_modified", async () => {
  const harness = await setupHarness(stageToDoneYaml(false), "insp-v13b-art-bad-plan");
  try {
    const runInputs = await prefixCreateRun(harness);
    await prefixStageEntry(harness, runInputs);
    const planPath = join(harness.dirs.runRoot, "run-plan", "plans", "1.json");
    const raw = await readFile(planPath, "utf8");
    await writeFile(planPath, `${raw}\n`);
    await expectInspectBindingFailure(harness, "damaged plan manifest", "artifact_modified");
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-artifacts: missing task revision manifest preserves artifact_missing", async () => {
  const harness = await setupHarness(stageToDoneYaml(false), "insp-v13b-art-missing-task");
  try {
    const runInputs = await prefixCreateRun(harness);
    await prefixStageEntry(harness, runInputs);
    await rm(join(harness.dirs.runRoot, "run-plan", "tasks", "task-a", "1.json"));
    await expectInspectBindingFailure(harness, "missing task manifest", "artifact_missing");
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-artifacts: damaged task revision manifest preserves artifact_modified", async () => {
  const harness = await setupHarness(stageToDoneYaml(false), "insp-v13b-art-bad-task");
  try {
    const runInputs = await prefixCreateRun(harness);
    await prefixStageEntry(harness, runInputs);
    const taskPath = join(harness.dirs.runRoot, "run-plan", "tasks", "task-a", "1.json");
    const raw = await readFile(taskPath, "utf8");
    await writeFile(taskPath, `${raw}\n`);
    await expectInspectBindingFailure(harness, "damaged task manifest", "artifact_modified");
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});


// --- V13-B corrective R1: previous-plan binding and lifecycle proof ---------

test("V13B-R1-D1: single-stage pending replan validates the old generation against plan r1", async () => {
  const harness = await setupHarness(PIPELINE_STAGE_TO_PLANNING, "insp-v13b-r1-single");
  try {
    await prefixPlanner2PlanAccepted(harness);
    await mutateGenerationPosition(harness, 0, 2);
    await expectInspectBindingFailure(harness, "previous-plan single-stage position");
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-R1-D1: reordered multi-stage pending replan keeps r1 position 1 valid", async () => {
  const harness = await setupHarness(PIPELINE_STAGE_TO_PLANNING, "insp-v13b-r1-multi-ok");
  try {
    await prefixReorderedReplanPlanAccepted(harness);
    const state = await readDurableState(harness);
    expect(state.plan_revisions.map((entry) => entry.revision)).toEqual([1, 2]);
    expect(state.generations[0]).toMatchObject({
      stage_id: "stage-1",
      stage_position: 1,
      plan_sha256: state.plan_revisions[0]?.sha256,
    });
    const restored = await restorePipelineV2AcceptedRunPlan({
      pipeline: harness.pipeline,
      runRoot: harness.dirs.runRoot,
      state,
    });
    expect(restored.compiled_plan.stages.map((stage) => stage.id)).toEqual([
      "stage-2",
      "stage-1",
      "stage-3",
    ]);
    const { before, after, outcome } = await inspectRun(harness);
    expect(expectReport(outcome).boundary).toEqual({
      kind: "plan_ready",
      planningExecutionIndex: 3,
      continuation: "resume_plan",
    });
    expect(before).toBe(after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-R1-D1: reordered multi-stage rejects r2's valid position on the r1 generation", async () => {
  const harness = await setupHarness(PIPELINE_STAGE_TO_PLANNING, "insp-v13b-r1-multi-pos2");
  try {
    await prefixReorderedReplanPlanAccepted(harness);
    await mutateGenerationPosition(harness, 0, 2);
    await expectInspectBindingFailure(harness, "previous-plan r2 position");
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-R1-D1: reordered multi-stage rejects an out-of-range previous-plan position", async () => {
  const harness = await setupHarness(PIPELINE_STAGE_TO_PLANNING, "insp-v13b-r1-multi-pos4");
  try {
    await prefixReorderedReplanPlanAccepted(harness);
    await mutateGenerationPosition(harness, 0, 4);
    await expectInspectBindingFailure(harness, "previous-plan out-of-range position");
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-R1-D1: reordered multi-stage rejects a foreign previous-plan stage id", async () => {
  const harness = await setupHarness(PIPELINE_STAGE_TO_PLANNING, "insp-v13b-r1-multi-stage-z");
  try {
    await prefixReorderedReplanPlanAccepted(harness);
    await mutateGenerationStageId(harness, 0, "stage-z");
    await expectInspectBindingFailure(harness, "previous-plan foreign stage id");
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-R1-D2: advanced lifecycle after the pending-replan planning execution is refused by inspect and resume", async () => {
  const cases: Array<{
    label: string;
    mutate: (harness: Harness) => Promise<void>;
  }> = [
    { label: "valid r1 binding but advanced lifecycle", mutate: async () => {} },
    {
      label: "stage_position=2 but advanced lifecycle",
      mutate: async (harness) => await mutateGenerationPosition(harness, 0, 2),
    },
    {
      label: "stage_id=stage-z but advanced lifecycle",
      mutate: async (harness) => await mutateGenerationStageId(harness, 0, "stage-z"),
    },
  ];
  for (const [position, entry] of cases.entries()) {
    const harness = await setupHarness(PIPELINE_STAGE_TO_PLANNING, `insp-v13b-r1-d2-${position}`);
    try {
      await prefixPlanner2PlanAccepted(harness);
      await harness.recording.dispatch({
        kind: "transition_committed",
        step: transitionStepFor(harness.pipeline, "planner2", "completed"),
        executionIndex: 3,
      } as never);
      await entry.mutate(harness);
      const reopened = await reopenHarness(harness);
      const before = await fingerprint(harness.dirs.runRoot);
      const inspectOutcome = await inspectPipelineV2Run({ runId: RUN_ID, stateRoot: harness.dirs.stateRoot });
      const fake = fakeRuntime();
      const resumed = await resumePipelineV2Run({
        pipeline: harness.pipeline,
        runId: RUN_ID,
        runRoot: harness.dirs.runRoot,
        sink: reopened as never,
        runtime: fake.runtime,
      }, NEUTRAL_CONTROL);
      const after = await fingerprint(harness.dirs.runRoot);
      expect(inspectOutcome.ok, `${entry.label}: inspect`).toBe(false);
      expectFailure(inspectOutcome, "pipeline_mismatch", { runRoot: harness.dirs.runRoot });
      const refused = resumed as { ok?: unknown; refused?: unknown; reason?: unknown };
      expect(refused.ok, `${entry.label}: resume ok`).toBe(false);
      expect(refused.refused, `${entry.label}: resume refused`).toBe(true);
      expect(refused.reason, `${entry.label}: resume reason`).toBe("pipeline_mismatch");
      expect(reopened.commands, `${entry.label}: commits`).toHaveLength(0);
      expect(fake.createCalls, `${entry.label}: sessions`).toHaveLength(0);
      expect(fake.runCalls, `${entry.label}: workers`).toHaveLength(0);
      expect(after, `${entry.label}: tree`).toBe(before);
    } finally {
      await rm(harness.dirs.root, { recursive: true, force: true });
    }
  }
});


// --- V13-B corrective R2: planning continuation integrity -------------------

test("V13B-R2-D3-manual-position: accepted replan continuation refuses a corrupt old generation before mutation", async () => {
  const harness = await setupHarness(stageToPlanningCycleYaml(true), "insp-r2-d3-manual-pos");
  try {
    await prefixReorderedReplanPlanAccepted(harness);
    await mutateGenerationPosition(harness, 0, 2);
    harness.recording = await reopenHarness(harness);
    const fake = fakeRuntime();
    await expectContinuationBindingRefusal(harness, "manual accepted replan position", fake, () =>
      resumePipelineV2RunAfterPlanningRunPlanHandoff({
        pipeline: harness.pipeline,
        runRoot: harness.dirs.runRoot,
        sink: harness.recording as never,
        runtime: fake.runtime,
        control: NEUTRAL_CONTROL,
        stageId: "stage-2",
        initialBudget: 2,
      }),
    );
    expect((await readDurableState(harness)).plan_revisions).toHaveLength(2);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-R2-D3-manual-stage: accepted replan continuation refuses a foreign old stage id before mutation", async () => {
  const harness = await setupHarness(stageToPlanningCycleYaml(true), "insp-r2-d3-manual-stage");
  try {
    await prefixReorderedReplanPlanAccepted(harness);
    await mutateGenerationStageId(harness, 0, "stage-z");
    harness.recording = await reopenHarness(harness);
    const fake = fakeRuntime();
    await expectContinuationBindingRefusal(harness, "manual accepted replan stage id", fake, () =>
      resumePipelineV2RunAfterPlanningRunPlanHandoff({
        pipeline: harness.pipeline,
        runRoot: harness.dirs.runRoot,
        sink: harness.recording as never,
        runtime: fake.runtime,
        control: NEUTRAL_CONTROL,
        stageId: "stage-2",
        initialBudget: 2,
      }),
    );
    expect((await readDurableState(harness)).plan_revisions).toHaveLength(2);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-R2-D3-auto-position: automatic accepted replan continuation refuses a corrupt old generation", async () => {
  const harness = await setupHarness(stageToPlanningCycleYaml(true), "insp-r2-d3-auto-pos");
  try {
    await prefixReorderedReplanPlanAccepted(harness);
    await mutateGenerationPosition(harness, 0, 2);
    harness.recording = await reopenHarness(harness);
    const fake = fakeRuntime();
    await expectContinuationBindingRefusal(harness, "auto accepted replan position", fake, () =>
      applyPipelineV2PlanReadyContinuation({
        pipeline: harness.pipeline,
        runRoot: harness.dirs.runRoot,
        sink: harness.recording as never,
        runtime: fake.runtime,
        control: NEUTRAL_CONTROL,
      }),
    );
    expect((await readDurableState(harness)).plan_revisions).toHaveLength(2);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-R2-D3-auto-stage: automatic accepted replan continuation refuses a foreign old stage id", async () => {
  const harness = await setupHarness(stageToPlanningCycleYaml(true), "insp-r2-d3-auto-stage");
  try {
    await prefixReorderedReplanPlanAccepted(harness);
    await mutateGenerationStageId(harness, 0, "stage-z");
    harness.recording = await reopenHarness(harness);
    const fake = fakeRuntime();
    await expectContinuationBindingRefusal(harness, "auto accepted replan stage id", fake, () =>
      applyPipelineV2PlanReadyContinuation({
        pipeline: harness.pipeline,
        runRoot: harness.dirs.runRoot,
        sink: harness.recording as never,
        runtime: fake.runtime,
        control: NEUTRAL_CONTROL,
      }),
    );
    expect((await readDurableState(harness)).plan_revisions).toHaveLength(2);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-R2-D3-manual-preaccept: manual continuation refuses a corrupt open generation before plan acceptance", async () => {
  const harness = await setupHarness(stageToPlanningCycleYaml(true), "insp-r2-d3-manual-pre");
  try {
    await prefixPlanner2Settled(harness);
    await mutateGenerationPosition(harness, 0, 2);
    harness.recording = await reopenHarness(harness);
    const fake = fakeRuntime();
    await expectContinuationBindingRefusal(harness, "manual pre-accept position", fake, () =>
      resumePipelineV2RunAfterPlanningRunPlanHandoff({
        pipeline: harness.pipeline,
        runRoot: harness.dirs.runRoot,
        sink: harness.recording as never,
        runtime: fake.runtime,
        control: NEUTRAL_CONTROL,
        stageId: "stage-1",
        initialBudget: 2,
      }),
    );
    expect((await readDurableState(harness)).plan_revisions.map((entry) => entry.revision)).toEqual([1]);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-R2-D3-auto-preaccept: automatic continuation refuses a corrupt open generation before plan acceptance", async () => {
  const harness = await setupHarness(stageToPlanningCycleYaml(true), "insp-r2-d3-auto-pre");
  try {
    await prefixPlanner2Settled(harness);
    await mutateGenerationStageId(harness, 0, "stage-z");
    harness.recording = await reopenHarness(harness);
    const fake = fakeRuntime();
    await expectContinuationBindingRefusal(harness, "auto pre-accept stage id", fake, () =>
      applyPipelineV2PlanReadyContinuation({
        pipeline: harness.pipeline,
        runRoot: harness.dirs.runRoot,
        sink: harness.recording as never,
        runtime: fake.runtime,
        control: NEUTRAL_CONTROL,
      }),
    );
    expect((await readDurableState(harness)).plan_revisions.map((entry) => entry.revision)).toEqual([1]);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-R2-D4: accepted replan missing the revised task is refused instead of plan_ready", async () => {
  const harness = await setupHarness(PIPELINE_STAGE_TO_PLANNING, "insp-r2-d4-missing-task");
  try {
    await prefixReplanWithProposal(harness, PROPOSAL_R2_WITHOUT_REVISED_TASK);
    const state = await readDurableState(harness);
    expect(state.plan_revisions).toHaveLength(2);
    await expectInspectBindingFailure(harness, "missing revised task", "run_state_invalid");
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-R2-D4: accepted replan with missing revise intent artifact is artifact_missing", async () => {
  const harness = await setupHarness(PIPELINE_STAGE_TO_PLANNING, "insp-r2-d4-missing-intent");
  try {
    await prefixReorderedReplanPlanAccepted(harness);
    await rm(join(harness.dirs.runRoot, "run-plan", "intents", "1.json"));
    await expectInspectBindingFailure(harness, "missing revise intent", "artifact_missing");
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-R2-D4: accepted replan with the revised task moved to another stage remains plan_ready", async () => {
  const harness = await setupHarness(PIPELINE_STAGE_TO_PLANNING, "insp-r2-d4-moved-task");
  try {
    await prefixReplanWithProposal(harness, PROPOSAL_R2_MOVED_REVISED_TASK);
    const { before, after, outcome } = await inspectRun(harness);
    expect(expectReport(outcome).boundary).toEqual({
      kind: "plan_ready",
      planningExecutionIndex: 3,
      continuation: "resume_plan",
    });
    expect(before).toBe(after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});


// --- V13-B corrective R3: repeated replan inspect regression ----------------

test("V13B-R3-D5-manual: second revise cycle before plan 3 acceptance reports plan_ready and continues to wait 3", async () => {
  const harness = await setupHarness(stageToPlanningCycleYaml(false), "insp-r3-d5-manual");
  try {
    await prefixSecondCyclePlanningSettled(harness, "manual");
    const state = await readDurableState(harness);
    expect(state.plan_revisions.map((entry) => [entry.revision, entry.origin_execution])).toEqual([
      [1, 1],
      [2, 3],
    ]);
    const inspected = await inspectRun(harness);
    expect(expectReport(inspected.outcome).boundary).toEqual({
      kind: "plan_ready",
      planningExecutionIndex: 5,
      continuation: "resume_plan",
    });
    expect(inspected.before).toBe(inspected.after);

    const fake = fakeRuntime({}, 100);
    const continued = await resumePipelineV2RunAfterPlanningRunPlanHandoff({
      pipeline: harness.pipeline,
      runRoot: harness.dirs.runRoot,
      sink: harness.recording as never,
      runtime: fake.runtime,
      control: NEUTRAL_CONTROL,
      stageId: "stage-1",
      initialBudget: 2,
    });
    if (continued.ok || !("waiting" in continued) || continued.waiting !== true) {
      throw new Error(`expected wait 3 after manual continuation, got ${JSON.stringify(continued)}`);
    }
    const after = await readDurableState(harness);
    expect(after.status).toBe("waiting");
    expect(after.waits).toHaveLength(3);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-R3-D5-auto: automatic second revise cycle before plan 3 acceptance reports plan_ready and continues to wait 3", async () => {
  const harness = await setupHarness(stageToPlanningCycleYaml(true), "insp-r3-d5-auto");
  try {
    await prefixSecondCyclePlanningSettled(harness, "automatic");
    const inspected = await inspectRun(harness);
    expect(expectReport(inspected.outcome).boundary).toEqual({
      kind: "plan_ready",
      planningExecutionIndex: 5,
      continuation: "resume",
    });
    expect(inspected.before).toBe(inspected.after);

    const fake = fakeRuntime({}, 100);
    const continued = await applyPipelineV2PlanReadyContinuation({
      pipeline: harness.pipeline,
      runRoot: harness.dirs.runRoot,
      sink: harness.recording as never,
      runtime: fake.runtime,
      control: NEUTRAL_CONTROL,
    });
    if (continued.ok || !("waiting" in continued) || continued.waiting !== true) {
      throw new Error(`expected wait 3 after automatic continuation, got ${JSON.stringify(continued)}`);
    }
    const after = await readDurableState(harness);
    expect(after.status).toBe("waiting");
    expect(after.waits).toHaveLength(3);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-R3-D5-accepted: after plan 3 acceptance the valid state remains plan_ready", async () => {
  const harness = await setupHarness(stageToPlanningCycleYaml(false), "insp-r3-d5-accepted");
  try {
    await prefixSecondCyclePlanningSettled(harness, "manual");
    await acceptPipelineV2PlanningRunPlan({
      pipeline: harness.pipeline,
      runRoot: harness.dirs.runRoot,
      sink: harness.recording as never,
    });
    const state = await readDurableState(harness);
    expect(state.plan_revisions.map((entry) => [entry.revision, entry.origin_execution])).toEqual([
      [1, 1],
      [2, 3],
      [3, 5],
    ]);
    const inspected = await inspectRun(harness);
    expect(expectReport(inspected.outcome).boundary).toEqual({
      kind: "plan_ready",
      planningExecutionIndex: 5,
      continuation: "resume_plan",
    });
    expect(inspected.before).toBe(inspected.after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-R3-D5-intent: missing wait-2 intent after plan 3 acceptance refuses artifact_missing", async () => {
  const harness = await setupHarness(stageToPlanningCycleYaml(false), "insp-r3-d5-intent");
  try {
    await prefixSecondCyclePlanningSettled(harness, "manual");
    await acceptPipelineV2PlanningRunPlan({
      pipeline: harness.pipeline,
      runRoot: harness.dirs.runRoot,
      sink: harness.recording as never,
    });
    await rm(join(harness.dirs.runRoot, "run-plan", "intents", "2.json"));
    await expectInspectBindingFailure(harness, "missing wait-2 intent", "artifact_missing");
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-R3-D5-task: missing revised task in accepted plan 3 refuses run_state_invalid", async () => {
  const harness = await setupHarness(stageToPlanningCycleYaml(false), "insp-r3-d5-task");
  try {
    await prefixSecondCyclePlanningSettled(harness, "manual", PROPOSAL_THIRD_WITHOUT_REVISED_TASK);
    await acceptPipelineV2PlanningRunPlan({
      pipeline: harness.pipeline,
      runRoot: harness.dirs.runRoot,
      sink: harness.recording as never,
    });
    await expectInspectBindingFailure(harness, "missing revised task in plan 3", "run_state_invalid");
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-R3-D5-binding-position: corrupt open generation before plan 3 acceptance still refuses pipeline_mismatch", async () => {
  const harness = await setupHarness(stageToPlanningCycleYaml(false), "insp-r3-d5-bind-pos");
  try {
    await prefixSecondCyclePlanningSettled(harness, "manual");
    await mutateGenerationPosition(harness, 1, 2);
    await expectInspectBindingFailure(harness, "second-cycle corrupt position");
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("V13B-R3-D5-binding-stage: corrupt open generation stage id before plan 3 acceptance still refuses pipeline_mismatch", async () => {
  const harness = await setupHarness(stageToPlanningCycleYaml(true), "insp-r3-d5-bind-stage");
  try {
    await prefixSecondCyclePlanningSettled(harness, "automatic");
    await mutateGenerationStageId(harness, 1, "stage-z");
    await expectInspectBindingFailure(harness, "second-cycle corrupt stage id");
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});


// --- R2 terminal recovery result integrity ----------------------------------

type TerminalBoundaryStage =
  | "before_publication"
  | "orphan_publication"
  | "after_publication"
  | "finalized";

async function buildTerminalBoundaryFixture(
  prefix: string,
  terminalResult: "success" | "failed",
  stage: TerminalBoundaryStage,
): Promise<Harness> {
  const harness = await setupHarness(
    controlPipelineYaml(true),
    prefix,
    { facts: terminalResult === "success" ? FACTS_ALPHA : FACTS_BETA },
  );
  const runInputs = await prefixCreateRun(harness);
  const accepted = await runAgentActivation(harness, runInputs, [], "coder", 1, {
    outputs: { report: JSON.stringify({ ok: true }) },
  });
  await runDecisionActivation(harness, runInputs, accepted, "check", 2);
  const terminalStateId = terminalResult === "success" ? "done" : "failed_end";
  await harness.recording.dispatch({
    kind: "terminal_reached",
    terminalStateId,
    terminalResult,
  } as never);
  if (stage === "orphan_publication" || stage === "after_publication" || stage === "finalized") {
    const published = await collectRunOutputs(harness.pipeline, runInputs, accepted);
    if (stage !== "orphan_publication") {
      await harness.recording.dispatch({
        kind: "run_outputs_published",
        outputs: published.outputs.map((entry) =>
          entry.present
            ? { id: entry.id, type: entry.type, required: entry.required, present: true, digest: entry.digest }
            : { id: entry.id, type: entry.type, required: entry.required, present: false },
        ),
      } as never);
    }
  }
  if (stage === "finalized") {
    await harness.recording.dispatch(
      terminalResult === "success"
        ? ({ kind: "run_succeeded" } as never)
        : ({ kind: "run_failed", reason: "terminal_failed" } as never),
    );
  }
  return harness;
}

async function corruptTerminalResult(
  harness: Harness,
  result: "success" | "failed",
): Promise<void> {
  const statePath = join(harness.dirs.runRoot, "state.json");
  const raw = JSON.parse(await readFile(statePath, "utf8")) as {
    terminal?: { state_id?: string; result?: string };
  };
  if (raw.terminal === undefined) throw new Error("fixture has no terminal record");
  raw.terminal.result = result;
  await writeFile(statePath, JSON.stringify(raw));
  // The durable loader accepts the structurally coherent corrupted record.
  await parsePipelineV2RunState(await readFile(statePath, "utf8"));
}

async function expectCorruptedTerminalRefused(
  harness: Harness,
  label: string,
): Promise<void> {
  const runRoot = harness.dirs.runRoot;
  const before = await fingerprint(runRoot);
  const inspectOutcome = await inspectPipelineV2Run({ runId: RUN_ID, stateRoot: harness.dirs.stateRoot });
  expectFailure(inspectOutcome, "pipeline_mismatch", { runRoot });
  const state = await readDurableState(harness);
  let restoreCause: unknown = null;
  try {
    await restorePipelineV2RuntimeContext(harness.pipeline, state, runRoot);
  } catch (cause) {
    restoreCause = cause;
  }
  expect(restoreCause, `${label}: restore refusal`).not.toBeNull();
  expect((restoreCause as { reason?: unknown }).reason, `${label}: restore reason`).toBe("pipeline_mismatch");
  const reopened = await reopenHarness(harness);
  const fake = fakeRuntime({}, 500);
  const result = await resumePipelineV2Run({
    pipeline: harness.pipeline,
    runId: RUN_ID,
    runRoot,
    sink: reopened as never,
    runtime: fake.runtime,
  }, NEUTRAL_CONTROL);
  const refused = result as { ok?: unknown; refused?: unknown; reason?: unknown };
  expect(refused.ok, `${label}: resume ok`).toBe(false);
  expect(refused.refused, `${label}: resume refused`).toBe(true);
  expect(refused.reason, `${label}: resume reason`).toBe("pipeline_mismatch");
  expect(reopened.commands, `${label}: commits`).toHaveLength(0);
  expect(fake.createCalls, `${label}: sessions`).toHaveLength(0);
  expect(fake.runCalls, `${label}: workers`).toHaveLength(0);
  expect(await fingerprint(runRoot), `${label}: tree unchanged`).toBe(before);
}

for (const corruption of [
  { original: "success" as const, forged: "failed" as const, label: "success->failed" },
  { original: "failed" as const, forged: "success" as const, label: "failed->success" },
]) {
  for (const stage of ["before_publication", "orphan_publication", "after_publication"] as const) {
    test(`R2 terminal integrity: ${corruption.label} at ${stage} refuses inspect, restore and resume`, async () => {
      const harness = await buildTerminalBoundaryFixture(
        `r2-${corruption.original}-${stage}`,
        corruption.original,
        stage,
      );
      try {
        await corruptTerminalResult(harness, corruption.forged);
        await expectCorruptedTerminalRefused(harness, `${corruption.label} @ ${stage}`);
      } finally {
        await rm(harness.dirs.root, { recursive: true, force: true });
      }
    });
  }
}

test("R2 terminal integrity: unmodified successful terminal recovers before publication exactly once", async () => {
  const harness = await buildTerminalBoundaryFixture("r2-control-success", "success", "before_publication");
  try {
    const intact = await inspectRun(harness);
    const report = expectReport(intact.outcome);
    expect(report.boundary).toEqual({ kind: "resumable", stateId: "done", transitionCount: 2 });
    expect(intact.before).toBe(intact.after);
    const reopened = await reopenHarness(harness);
    const fake = fakeRuntime({}, 600);
    const result = await resumePipelineV2Run({
      pipeline: harness.pipeline,
      runId: RUN_ID,
      runRoot: harness.dirs.runRoot,
      sink: reopened as never,
      runtime: fake.runtime,
    }, NEUTRAL_CONTROL);
    expectResumeSuccess(result);
    const state = await readDurableState(harness);
    expect(state.status).toBe("success");
    expect(state.run_outputs).toHaveLength(1);
    const retry = await reopenHarness(harness);
    const second = await resumePipelineV2Run({
      pipeline: harness.pipeline,
      runId: RUN_ID,
      runRoot: harness.dirs.runRoot,
      sink: retry as never,
      runtime: fakeRuntime({}, 601).runtime,
    }, NEUTRAL_CONTROL);
    expect((second as { ok?: unknown }).ok).toBe(false);
    expect(retry.commands).toHaveLength(0);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("R2 terminal integrity: unmodified failed terminal adopts orphan publication exactly once", async () => {
  const harness = await buildTerminalBoundaryFixture("r2-control-failed-orphan", "failed", "orphan_publication");
  try {
    const outputsPath = join(harness.dirs.runRoot, "outputs", "report");
    const beforeStat = await stat(outputsPath);
    const beforeBytes = await readFile(outputsPath);
    const intact = await inspectRun(harness);
    const report = expectReport(intact.outcome);
    expect(report.boundary).toEqual({ kind: "resumable", stateId: "failed_end", transitionCount: 2 });
    expect(report.outputs).toEqual([]);
    expect(intact.before).toBe(intact.after);
    const reopened = await reopenHarness(harness);
    const fake = fakeRuntime({}, 700);
    const result = await resumePipelineV2Run({
      pipeline: harness.pipeline,
      runId: RUN_ID,
      runRoot: harness.dirs.runRoot,
      sink: reopened as never,
      runtime: fake.runtime,
    }, NEUTRAL_CONTROL);
    const resumed = result as { ok?: unknown; reason?: unknown; state?: PipelineV2RunState };
    expect(resumed.ok).toBe(false);
    expect(resumed.reason).toBe("terminal_failed");
    expect(resumed.state?.terminal).toEqual({ state_id: "failed_end", result: "failed" });
    expect(resumed.state?.run_outputs).toHaveLength(1);
    const afterStat = await stat(outputsPath);
    expect(afterStat.ino).toBe(beforeStat.ino);
    expect(afterStat.mode).toBe(beforeStat.mode);
    expect(afterStat.mtimeMs).toBe(beforeStat.mtimeMs);
    expect(await readFile(outputsPath)).toEqual(beforeBytes);
    const retry = await reopenHarness(harness);
    const second = await resumePipelineV2Run({
      pipeline: harness.pipeline,
      runId: RUN_ID,
      runRoot: harness.dirs.runRoot,
      sink: retry as never,
      runtime: fakeRuntime({}, 701).runtime,
    }, NEUTRAL_CONTROL);
    expect((second as { ok?: unknown }).ok).toBe(false);
    expect(retry.commands).toHaveLength(0);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("R2 terminal integrity: finalized terminal inspect keeps compiled success and failed identity", async () => {
  for (const terminalResult of ["success", "failed"] as const) {
    const harness = await buildTerminalBoundaryFixture(
      `r2-finalized-${terminalResult}`,
      terminalResult,
      "finalized",
    );
    try {
      const inspected = await inspectRun(harness);
      const report = expectReport(inspected.outcome);
      expect(report.status).toBe(terminalResult === "success" ? "succeeded" : "failed");
      expect(report.boundary).toEqual(
        terminalResult === "success"
          ? { kind: "succeeded", terminalStateId: "done" }
          : { kind: "failed", reason: "terminal_failed" },
      );
      expect(inspected.before).toBe(inspected.after);
    } finally {
      await rm(harness.dirs.root, { recursive: true, force: true });
    }
  }
});


// --- R2.1 finalized inspect transition integrity ----------------------------

async function mutateFinalizedState(
  harness: Harness,
  mutate: (state: Record<string, unknown>) => void,
): Promise<void> {
  const statePath = join(harness.dirs.runRoot, "state.json");
  const raw = JSON.parse(await readFile(statePath, "utf8")) as Record<string, unknown>;
  mutate(raw);
  await writeFile(statePath, JSON.stringify(raw));
  // The static loader accepts the structurally coherent history; the compiled
  // graph target/index is owned by restore/inspect verification.
  await parsePipelineV2RunState(await readFile(statePath, "utf8"));
}

test("R2.1 finalized inspect: beta outcome recorded as done/success is pipeline_mismatch", async () => {
  const harness = await buildTerminalBoundaryFixture("r21-beta-done", "success", "finalized");
  try {
    await mutateFinalizedState(harness, (raw) => {
      const executions = raw["executions"] as Array<Record<string, unknown>>;
      const decisionExecution = executions[1]!;
      decisionExecution["result"] = {
        status: "selected",
        outcome: "beta",
        decision: "beta",
        rule_id: "rule-b",
        active_constraint_ids: [],
      };
      const transitions = raw["transitions"] as Array<Record<string, unknown>>;
      const decisionTransition = transitions[1]!;
      decisionTransition["outcome"] = "beta";
      decisionTransition["index"] = 1;
    });
    const { before, after, outcome } = await inspectRun(harness);
    expectFailure(outcome, "pipeline_mismatch", { runRoot: harness.dirs.runRoot });
    expect(before).toBe(after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("R2.1 finalized inspect: alpha outcome recorded as failed_end/failed is pipeline_mismatch", async () => {
  const harness = await buildTerminalBoundaryFixture("r21-alpha-failed", "failed", "finalized");
  try {
    await mutateFinalizedState(harness, (raw) => {
      const executions = raw["executions"] as Array<Record<string, unknown>>;
      const decisionExecution = executions[1]!;
      decisionExecution["result"] = {
        status: "selected",
        outcome: "alpha",
        decision: "alpha",
        rule_id: "rule-a",
        active_constraint_ids: [],
      };
      const transitions = raw["transitions"] as Array<Record<string, unknown>>;
      const decisionTransition = transitions[1]!;
      decisionTransition["outcome"] = "alpha";
      decisionTransition["index"] = 0;
    });
    const { before, after, outcome } = await inspectRun(harness);
    expectFailure(outcome, "pipeline_mismatch", { runRoot: harness.dirs.runRoot });
    expect(before).toBe(after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});

test("R2.1 finalized inspect: incorrect ordinary transition index is pipeline_mismatch", async () => {
  const harness = await buildTerminalBoundaryFixture("r21-ordinary-index", "success", "finalized");
  try {
    await mutateFinalizedState(harness, (raw) => {
      const transitions = raw["transitions"] as Array<Record<string, unknown>>;
      const ordinaryTransition = transitions[0]!;
      ordinaryTransition["index"] = 1;
    });
    const { before, after, outcome } = await inspectRun(harness);
    expectFailure(outcome, "pipeline_mismatch", { runRoot: harness.dirs.runRoot });
    expect(before).toBe(after);
  } finally {
    await rm(harness.dirs.root, { recursive: true, force: true });
  }
});
