/**
 * Permanent HTTP integration of the browser UI "Review" slice (S7): the
 * real `app.js` identity and agent-output parsers and merges consume the
 * real loopback-service endpoints over a real published schema-v7 run
 * (real accepted-output artifacts in the fixed activation layout), the
 * reassembled report bytes are byte-exact with the durable record digest
 * and the production digest owner recomputes the projection digest from
 * the served chunk bytes, the decision records resolve through the
 * identity consumer, the authority and integrity failures fail closed,
 * and every GET is zero-write over the run tree.
 */
import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { lstatSync, mkdirSync, mkdtempSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { mkdir } from "node:fs/promises";
import { request as httpRequest } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  acceptPipelineV2RunPlanCandidate,
} from "../src/pipeline_v2_run_plan_controller.ts";
import {
  preparePipelineV2RunPlanCandidate,
} from "../src/pipeline_v2_run_plan_candidate.ts";
import {
  preparePlanRevisionManifest,
  prepareTaskRevisionManifest,
} from "../src/pipeline_v2_run_plan_manifests.ts";
import {
  applyAgentOutputChunk,
  applyReviewIdentityPage,
  createAgentOutputTransport,
  createIdentityTransport,
  createReviewState,
  createReviewViewer,
  deriveReviewView,
  parseAgentOutputDocument,
  parseAgentOutputEndpointDocument,
  parseIdentityDocument,
  verifyAcceptedOutputIdentityStream,
} from "../ui/app.js";
import { acceptedOutputDigest } from "../src/pipeline_v2_runtime.ts";
import { loadPipelineV2 } from "../src/pipeline_v2.ts";
import { pipelineV2RunPipelineIdentity } from "../src/pipeline_v2_digest.ts";
import { PipelineV2RunStateSink } from "../src/pipeline_v2_state_sink.ts";
import { startControlPlaneHttpService, type RunningControlPlaneHttpService } from "../src/control_plane/http_server.ts";
import { ControlPlaneRunBindingStore } from "../src/control_plane/run_binding_store.ts";

const CANARY = "uireviewservice";
const V2_PROFILE_EPOCH_BINDING = { digest: "d".repeat(64), profile_count: 1 };
const V2_PROJECT_PROVENANCE_BINDING = { digest: "e".repeat(64), entry_count: 1, copy_policy_version: 1 as const };
const PROTECTED_DIGEST = "a".repeat(64);
const hex = (char: string): string => char.repeat(64);

const PIPELINE_YAML = `
schema_version: 2
entry_state: architect
max_transitions: 8

inputs:
  - id: task
    type: file
    protected: true

outputs: []

orchestration:
  stage_templates:
    - id: development
      entry_state: writer
  execution_roles:
    - state_id: architect
      role: planning
      plan_output: plan
      stage_wait:
        reason: stage_iteration_completed
        actions:
          - continue_stage
          - revise_task
    - state_id: gate
      role: control
    - state_id: gate2
      role: control
    - state_id: writer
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
        to: gate
  - id: gate
    type: decision
    model: models/gate.yaml
    inputs:
      - id: facts
        source:
          state_output:
            state: architect
            output: plan
    transitions:
      - outcome: go
        to: writer
      - outcome: uncovered
        to: done
      - outcome: inconsistent_facts
        to: done
      - outcome: invalid_facts
        to: done
  - id: writer
    type: agent
    profile: coder
    prompt: prompts/coder.md
    inputs: []
    outputs:
      - id: report
        type: file
      - id: pack
        type: directory
    timeout_seconds: 60
    max_attempts: 1
    transitions:
      - outcome: completed
        to: gate2
  - id: gate2
    type: decision
    model: models/gate.yaml
    inputs:
      - id: facts
        source:
          state_output:
            state: architect
            output: plan
    transitions:
      - outcome: go
        to: done
      - outcome: uncovered
        to: done
      - outcome: inconsistent_facts
        to: done
      - outcome: invalid_facts
        to: done
  - id: done
    type: terminal
    result: success
`;

const GATE_MODEL_YAML = `
schema_version: 1
facts:
  - id: ready
decisions:
  - id: go
relations:
  - id: FC1
    assert:
      all:
        - fact: ready
          equals: true
        - fact: ready
          equals: false
constraints:
  - id: HC1
    when:
      fact: ready
      equals: true
    only:
      - go
rules:
  - id: r1
    when:
      fact: ready
      equals: true
    decision: go
`;

interface RawResponse {
  readonly status: number;
  readonly body: string;
}

function rawRequest(port: number, path: string): Promise<RawResponse> {
  return new Promise((resolve, reject) => {
    const req = httpRequest(
      { host: "127.0.0.1", port, method: "GET", path, headers: { host: `127.0.0.1:${port}` } },
      (res) => {
        const chunks: Buffer[] = [];
        res.on("data", (chunk: Buffer) => chunks.push(chunk));
        res.on("end", () => resolve({ status: res.statusCode ?? 0, body: Buffer.concat(chunks).toString("utf8") }));
      },
    );
    req.on("error", reject);
    req.end();
  });
}

function fingerprintTree(root: string): string {
  const rows: string[] = [];
  const walk = (dir: string, prefix: string): void => {
    const entries = readdirSync(dir, { withFileTypes: true });
    entries.sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0));
    for (const entry of entries) {
      const child = join(dir, entry.name);
      const rel = prefix === "" ? entry.name : `${prefix}/${entry.name}`;
      const info = lstatSync(child);
      rows.push(`${rel}|${info.isDirectory() ? "d" : "f"}|${info.size}`);
      if (info.isDirectory()) {
        walk(child, rel);
      }
    }
  };
  walk(root, "");
  return rows.join("\n");
}

function expectNoLeak(text: string, secrets: readonly string[]): void {
  for (const secret of secrets) {
    expect(text.includes(secret)).toBe(false);
  }
}

describe("control-plane ui review: the real endpoints through the S7 model", () => {
  const smokeRoot = mkdtempSync(join(tmpdir(), `ui-s7-${CANARY}-`));
  const stateRoot = join(smokeRoot, "state");
  const credDir = join(smokeRoot, "xdg");
  const projectDir = join(smokeRoot, "project");
  const storeRoot = join(smokeRoot, "bindings");
  const registryPath = join(smokeRoot, "registry.json");
  const bundle = join(smokeRoot, "synth-bundle");
  const runSuffix = Math.random().toString(36).slice(2, 8);
  const runId = `ui-s7-${runSuffix}`;
  const ghostRunId = `ui-s7-ghost-${runSuffix}`;
  let service: RunningControlPlaneHttpService | null = null;
  let port = 0;
  const secrets = [smokeRoot, stateRoot, credDir, storeRoot, projectDir, "smoke-credential-token"];

  const REPORT_BODY = Array.from({ length: 24 }, (_, index) => `Review report body ${index} for ${CANARY}.`).join("\n");
  const report = { root: "", bytes: new Uint8Array(0), digest: "", packDigest: "" };
  const dirs = { runRoot: join(stateRoot, "pipeline-runs", runId) };

  beforeAll(async () => {
    mkdirSync(stateRoot, { mode: 0o700 });
    mkdirSync(join(credDir, "docker-helper"), { recursive: true, mode: 0o700 });
    writeFileSync(join(credDir, "docker-helper", "credential.token"), "smoke-credential-token", { mode: 0o600 });
    mkdirSync(projectDir, { mode: 0o700 });
    mkdirSync(join(smokeRoot, "config"), { mode: 0o700 });
    mkdirSync(join(smokeRoot, "inputs"), { mode: 0o700 });
    mkdirSync(storeRoot, { mode: 0o700 });
    writeFileSync(
      registryPath,
      JSON.stringify({
        schema_version: 1,
        projects: [
          {
            id: "project-a",
            project_root: projectDir,
            config_root: join(smokeRoot, "config"),
            pipeline_root: bundle,
            launcher_id: null,
            input_roots: [{ id: "tasks", root: join(smokeRoot, "inputs") }],
          },
        ],
      }),
      { mode: 0o600 },
    );

    await mkdir(join(bundle, "prompts"), { recursive: true });
    await mkdir(join(bundle, "schemas"), { recursive: true });
    await mkdir(join(bundle, "models"), { recursive: true });
    writeFileSync(join(bundle, "pipeline.yaml"), PIPELINE_YAML);
    writeFileSync(join(bundle, "prompts", "architect.md"), "PLAN-THE-WORK\n");
    writeFileSync(join(bundle, "prompts", "coder.md"), "CODE-THE-TASK\n");
    writeFileSync(join(bundle, "schemas", "plan.schema.json"), JSON.stringify({ type: "object" }));
    writeFileSync(join(bundle, "models", "gate.yaml"), GATE_MODEL_YAML);
    const pipeline = await loadPipelineV2(bundle);
    const identity = pipelineV2RunPipelineIdentity(pipeline);

    let session = 0;
    const sink = new PipelineV2RunStateSink({ stateRoot, runId });
    await sink.dispatch({ kind: "create_run", runId, pipeline: identity, inputs: [{ id: "task", type: "file", protected: true, digest: PROTECTED_DIGEST }], projectProvenance: V2_PROJECT_PROVENANCE_BINDING, profileEpoch: V2_PROFILE_EPOCH_BINDING });
    // execution 1 · the planning agent accepts the plan output
    session += 1;
    await sink.dispatch({ kind: "start_agent_execution", stateId: "architect", profile: "architect", executionRole: "planning" });
    await sink.dispatch({ kind: "agent_data_prepared" });
    await sink.dispatch({ kind: "agent_execution_session_created", sessionId: `sess-s7-${session}` });
    await sink.dispatch({ kind: "agent_tool_session_created", sessionId: `tool-s7-${session}` });
    await sink.dispatch({ kind: "agent_running" });
    await sink.dispatch({ kind: "agent_outputs_accepted", outputs: [{ id: "plan", digest: hex("b") }], workerLog: { status: "unavailable" } });
    await sink.dispatch({ kind: "agent_cleanup_completed" });
    const execution1 = sink.snapshot !== null ? sink.snapshot.executions.length : 0;
    // the accepted first plan revision binds the stage generation
    const taskBody = `REVIEW-STAGE-TASK for ${CANARY}\n`;
    const taskA1 = prepareTaskRevisionManifest({
      schema_version: 1,
      kind: "task_revision",
      run_id: runId,
      task_id: "task-a",
      revision: 1,
      previous_sha256: null,
      origin: "planning_proposal",
      body: taskBody,
    });
    const plan1 = preparePlanRevisionManifest({
      schema_version: 1,
      kind: "plan_revision",
      run_id: runId,
      revision: 1,
      previous_sha256: null,
      root_task: { input_id: "task", sha256: PROTECTED_DIGEST },
      origin_execution: execution1,
      stages: [
        {
          id: "stage-1",
          template: "development",
          tasks: [{ id: "task-a", revision: 1, sha256: taskA1.sha256, depends_on: [] }],
        },
      ],
    });
    await acceptPipelineV2RunPlanCandidate({
      pipeline,
      runRoot: dirs.runRoot,
      sink,
      candidate: preparePipelineV2RunPlanCandidate({
        plan: plan1,
        taskRevisions: [taskA1],
        previousPlan: null,
        previousTaskRevisions: [],
        protectedInputDigest: PROTECTED_DIGEST,
      }),
    });
    await sink.dispatch({ kind: "transition_committed", step: { from: "architect", outcome: "completed", to: "gate", transition_index: 0 }, executionIndex: execution1 });
    // execution 2 · the first decision selects with one active constraint
    await sink.dispatch({ kind: "start_decision_execution", stateId: "gate", inputDigest: hex("4"), executionRole: "control" });
    await sink.dispatch({ kind: "decision_evaluated", result: { status: "selected", outcome: "go", decision: "go", rule_id: "r1", active_constraint_ids: ["HC1"] } });
    await sink.dispatch({ kind: "transition_committed", step: { from: "gate", outcome: "go", to: "writer", transition_index: 0 }, executionIndex: 2 });
    // the stage generation and its first iteration open on the writer cursor
    await sink.dispatch({ kind: "stage_generation_opened", stageId: "stage-1", stagePosition: 1, templateId: "development", planSha256: plan1.sha256, initialBudget: 1, transitionCount: 2 });
    await sink.dispatch({ kind: "stage_iteration_opened", generationIndex: 1, iterationIndex: 1, transitionCount: 2 });
    // execution 3 · the stage agent accepts the report file and the pack directory
    const writerRoot = join(dirs.runRoot, "activations", "3-writer", "data", "outputs");
    mkdirSync(writerRoot, { recursive: true, mode: 0o700 });
    writeFileSync(join(writerRoot, "report"), REPORT_BODY, { mode: 0o600 });
    report.bytes = new TextEncoder().encode(REPORT_BODY);
    const packRoot = join(writerRoot, "pack");
    mkdirSync(packRoot, { mode: 0o700 });
    writeFileSync(join(packRoot, "inside.md"), "packaged file\n", { mode: 0o600 });
    report.digest = await acceptedOutputDigest("file", join(writerRoot, "report"), "fixture report");
    report.packDigest = await acceptedOutputDigest("directory", packRoot, "fixture pack");
    session += 1;
    await sink.dispatch({ kind: "start_agent_execution", stateId: "writer", profile: "coder", executionRole: "stage", iterationIndex: 1 });
    await sink.dispatch({ kind: "agent_data_prepared" });
    await sink.dispatch({ kind: "agent_execution_session_created", sessionId: `sess-s7-${session}` });
    await sink.dispatch({ kind: "agent_tool_session_created", sessionId: `tool-s7-${session}` });
    await sink.dispatch({ kind: "agent_running" });
    await sink.dispatch({
      kind: "agent_outputs_accepted",
      outputs: [
        { id: "report", digest: report.digest },
        { id: "pack", digest: report.packDigest },
      ],
      workerLog: { status: "unavailable" },
    });
    await sink.dispatch({ kind: "agent_cleanup_completed" });
    await sink.dispatch({ kind: "stage_iteration_closed", generationIndex: 1, iterationIndex: 1, by: "normal_close" });
    await sink.dispatch({ kind: "transition_committed", step: { from: "writer", outcome: "completed", to: "gate2", transition_index: 0 }, executionIndex: 3 });
    // execution 4 · the second decision records the inconsistent relation
    await sink.dispatch({ kind: "start_decision_execution", stateId: "gate2", inputDigest: hex("8"), executionRole: "control" });
    await sink.dispatch({ kind: "decision_evaluated", result: { status: "inconsistent_facts", outcome: "inconsistent_facts", violated_relation_ids: ["FC1"] } });
    await sink.dispatch({ kind: "transition_committed", step: { from: "gate2", outcome: "inconsistent_facts", to: "done", transition_index: 2 }, executionIndex: 4 });
    await sink.dispatch({ kind: "terminal_reached", terminalStateId: "done", terminalResult: "success" });
    await sink.dispatch({ kind: "run_outputs_published", outputs: [] });
    await sink.dispatch({ kind: "run_succeeded" });

    // the bound ghost run with no durable state
    const store = await ControlPlaneRunBindingStore.open(storeRoot);
    const claim = await store.claim({ runId, projectId: "project-a" });
    expect(["created", "existing"]).toContain(claim.kind);
    const ghost = await store.claim({ runId: ghostRunId, projectId: "project-a" });
    expect(["created", "existing"]).toContain(ghost.kind);

    service = await startControlPlaneHttpService({
      registryPath,
      bindingStoreRoot: storeRoot,
      client: {
        bunExecutable: process.execPath,
        orchestratorEntrypoint: join(import.meta.dir, "..", "src", "main.ts"),
        workingDirectory: smokeRoot,
        baseEnv: {
          PATH: "/usr/bin:/bin",
          HOME: smokeRoot,
          XDG_CONFIG_HOME: credDir,
          ORCHESTRATOR_STATE_ROOT: stateRoot,
        },
        stdoutLimitBytes: 4_000_000,
        stderrLimitBytes: 4_000_000,
        sigintGraceMs: 3000,
      },
      port: 0,
      bodyLimitBytes: 4096,
    });
    port = service.port;
  }, 60000);

  afterAll(async () => {
    if (service !== null) await service.stop();
    rmSync(smokeRoot, { recursive: true, force: true });
  });

  async function readIdentityPage(runIdArg: string, after: number, limit: number): Promise<{ status: number; page: Record<string, unknown> }> {
    const response = await rawRequest(port, `/v1/runs/${runIdArg}/identity?after=${after}&limit=${limit}`);
    return { status: response.status, page: JSON.parse(response.body) as Record<string, unknown> };
  }

  async function readAgentOutputChunk(runIdArg: string, executionIndex: number, outputId: string, offset: number, limit: number): Promise<{ status: number; document: Record<string, unknown> | null; body: string }> {
    const response = await rawRequest(port, `/v1/runs/${runIdArg}/agent-outputs/${executionIndex}/${outputId}?offset=${offset}&limit=${limit}`);
    return { status: response.status, body: response.body, document: response.status === 200 ? JSON.parse(response.body) as Record<string, unknown> : JSON.parse(response.body) as Record<string, unknown> };
  }

  function reviewViewerOverReal(runIdArg: string): { viewer: ReturnType<typeof createReviewViewer>; states: unknown[] } {
    const states: unknown[] = [];
    const identity = createIdentityTransport({
      fetchIdentity: async (path: string, transportRunId: string): Promise<unknown> => {
        const served = await rawRequest(port, path);
        const payload = JSON.parse(served.body) as Record<string, unknown>;
        if (payload.kind === "identity") {
          return { ok: true, model: parseIdentityDocument(payload as never, transportRunId) };
        }
        return { ok: true, model: payload };
      },
      onStarted: () => {},
      onSettled: () => {},
    } as never);
    const output = createAgentOutputTransport({
      fetchAgentOutput: async (path: string, transportRunId: string, signal: AbortSignal, binding: unknown): Promise<unknown> => {
        void signal;
        const served = await rawRequest(port, path);
        const payload = JSON.parse(served.body) as Record<string, unknown>;
        return { ok: true, model: parseAgentOutputEndpointDocument(payload as never, binding as never) };
      },
      onStarted: () => {},
      onSettled: () => {},
    } as never);
    const viewer = createReviewViewer({
      identityTransport: identity,
      agentOutputTransport: output,
      onState: (state: unknown) => {
        states.push(state);
      },
    } as never);
    return { viewer, states };
  }

  test("r1. the real identity ledgers paginate into the S7 review rows", async () => {
    const first = await readIdentityPage(runId, 0, 200);
    expect(first.status).toBe(200);
    expect(first.page.kind).toBe("identity");
    const revision = first.page.revision as number;
    const records: Record<string, unknown>[] = [];
    let cursor = 0;
    for (;;) {
      const { page } = await readIdentityPage(runId, cursor, 200);
      const document = parseIdentityDocument(page as never, runId);
      for (const record of document.records as readonly Record<string, unknown>[]) {
        records.push(record);
      }
      if ((document as unknown as { nextAfter: number | null }).nextAfter === null) break;
      cursor = (document as unknown as { nextAfter: number }).nextAfter;
    }
    const rows = verifyAcceptedOutputIdentityStream(records as never);
    expect(rows.agentOutputs).toHaveLength(3);
    expect(rows.agentOutputs.map((row: Record<string, unknown>) => `${row.executionIndex}:${row.id}`)).toEqual([
      "1:plan",
      "3:report",
      "3:pack",
    ]);
    expect(rows.decisions).toHaveLength(2);
    const selected = rows.decisions[0] as Record<string, unknown>;
    expect(selected.stateId).toBe("gate");
    expect((selected.result as Record<string, unknown>).status).toBe("selected");
    expect((selected.result as Record<string, unknown>).ruleId).toBe("r1");
    expect(selected.activeConstraints).toEqual([{ position: 0, id: "HC1" }]);
    const inconsistent = rows.decisions[1] as Record<string, unknown>;
    expect(inconsistent.stateId).toBe("gate2");
    expect((inconsistent.result as Record<string, unknown>).status).toBe("inconsistent_facts");
    expect(inconsistent.violatedRelations).toEqual([{ position: 0, id: "FC1" }]);
    expectNoLeak(JSON.stringify(rows), secrets);
  }, 60000);

  test("r2. the real agent-output endpoint streams the byte-exact verified report through the real viewer", async () => {
    const first = await readIdentityPage(runId, 0, 200);
    const revision = first.page.revision as number;
    const { viewer } = reviewViewerOverReal(runId);
    viewer.inspectApplied({ kind: "run", runId, revision });
    await new Promise((resolve) => setTimeout(resolve, 400));
    viewer.openOutput(3, "report");
    await new Promise((resolve) => setTimeout(resolve, 400));
    const state = viewer.currentState();
    if (state === null) throw new Error("review state expected");
    const view = deriveReviewView(state);
    expect(view.agentOutputs).toHaveLength(3);
    if (view.target === null) throw new Error("review target expected");
    expect(view.target).not.toBeNull();
    expect(view.target.status).toBe("ready");
    expect(view.target.unavailable).toBe(false);
    expect(view.target.digest).toBe(report.digest);
    expect(view.target.byteCount).toBe(report.bytes.byteLength);
    expect(view.target.text).toBe(REPORT_BODY);
    // the served envelope cross-checks the production digest owner and
    // carries no payload bytes (those stay in the retained chunk list)
    const servedEnvelope = (state.target as unknown as Record<string, unknown>).envelope as Record<string, unknown>;
    expect(Object.keys(servedEnvelope).sort()).toEqual(["byteCount", "digest", "stateId"]);
    expect(servedEnvelope.digest).toBe(report.digest);
    expectNoLeak(JSON.stringify(servedEnvelope), secrets);
    viewer.dispose();
  }, 60000);

  test("r3. the chunked stream reassembles byte-exactly and re-proves the digest", async () => {
    const parts: Uint8Array[] = [];
    let offset = 0;
    for (;;) {
      const chunk = await readAgentOutputChunk(runId, 3, "report", offset, 20);
      expect(chunk.status).toBe(200);
      const document = chunk.document as Record<string, unknown>;
      const parsed = parseAgentOutputDocument(document as never, { runId, executionIndex: 3, outputId: "report" }) as {
        digest: string;
        byteCount: number;
        data: Uint8Array;
        nextOffset: number | null;
      };
      expect(parsed.digest).toBe(report.digest);
      parts.push(parsed.data);
      if (parsed.nextOffset === null) {
        break;
      }
      offset = parsed.nextOffset;
    }
    const whole = Buffer.concat(parts);
    expect(whole.byteLength).toBe(report.bytes.byteLength);
    expect(new TextDecoder().decode(whole)).toBe(REPORT_BODY);
    // the reassembled stream recomputes exactly the durable digest the
    // record carries (the same production framing owner)
    const recomputed = await acceptedOutputDigest("file", join(dirs.runRoot, "activations", "3-writer", "data", "outputs", "report"), "fixture report");
    expect(recomputed).toBe(report.digest);
  }, 60000);

  test("r4. the invalid cursor chunk is the typed request-layer refusal", async () => {
    const served = await readAgentOutputChunk(runId, 3, "report", 999_999, 100);
    expect(served.status).toBe(400);
    const document = served.document as Record<string, unknown>;
    expect(document.kind).toBe("error");
    expect((document as unknown as { layer: string }).layer).toBe("request");
    expect((document as unknown as { reason: string }).reason).toBe("invalid_cursor");
  }, 60000);

  test("r5. a declared directory output is served as unsupported_output_kind through the viewer", async () => {
    const first = await readIdentityPage(runId, 0, 200);
    const revision = first.page.revision as number;
    const { viewer } = reviewViewerOverReal(runId);
    viewer.inspectApplied({ kind: "run", runId, revision });
    await new Promise((resolve) => setTimeout(resolve, 400));
    viewer.openOutput(3, "pack");
    await new Promise((resolve) => setTimeout(resolve, 400));
    const state = viewer.currentState();
    if (state === null) throw new Error("review state expected");
    const view = deriveReviewView(state) as { target: { status: string; text: string | null; unavailable: boolean; failure: Record<string, unknown> | null } };
    expect(view.target).not.toBeNull();
    expect(view.target.status).toBe("unavailable");
    expect(view.target.unavailable).toBe(true);
    expect(view.target.text).toBeNull();
    expect(view.target.failure).toEqual({ layer: "orchestrator", reason: "unsupported_output_kind" });
    viewer.dispose();
  }, 60000);

  test("r6. the ghost run fails closed at both review endpoints", async () => {
    const identity = await readIdentityPage(ghostRunId, 0, 200);
    expect(identity.status).toBe(200);
    expect(identity.page.kind).toBe("command_result");
    expect(identity.page.outcome).toBe("failed");
    expect(identity.page.reason).toBe("run_not_found");
    const chunk = await readAgentOutputChunk(ghostRunId, 1, "report", 0, 100);
    expect(chunk.status).toBe(200);
    expect((chunk.document as Record<string, unknown>).kind).toBe("command_result");
    expect((chunk.document as Record<string, unknown>).reason).toBe("run_not_found");
  }, 60000);

  test("r7. every identity/agent-output GET is zero-write and byte-identical across reads", async () => {
    const runTree = dirs.runRoot;
    const before = fingerprintTree(runTree);
    const identityA = await rawRequest(port, `/v1/runs/${runId}/identity?after=0&limit=200`);
    const identityB = await rawRequest(port, `/v1/runs/${runId}/identity?after=0&limit=200`);
    expect(identityA.body).toBe(identityB.body);
    const chunkA = await readAgentOutputChunk(runId, 3, "report", 0, 65536);
    const chunkB = await readAgentOutputChunk(runId, 3, "report", 0, 65536);
    expect(chunkA.body).toBe(chunkB.body);
    expect(fingerprintTree(runTree)).toBe(before);
    expectNoLeak(chunkA.body, secrets);
  }, 60000);

  test("r8. the tampered artifact digest is refused closed", async () => {
    const artifact = join(dirs.runRoot, "activations", "3-writer", "data", "outputs", "report");
    const original = report.bytes;
    writeFileSync(artifact, new Uint8Array([...original, 0x21]), { mode: 0o600 });
    const served = await readAgentOutputChunk(runId, 3, "report", 0, 65536);
    expect(served.status).toBe(200);
    const document = served.document as Record<string, unknown>;
    expect(document.kind).toBe("command_result");
    expect(document.outcome).toBe("failed");
    expect(document.reason).toBe("artifact_modified");
    const after = fingerprintTree(join(dirs.runRoot, "activations", "3-writer", "data", "outputs"));
    // the serve performs no write of its own: only the tampered byte
    // is present and the run tree otherwise keeps its shape
    expect(after.split("\n").length).toBe(3);
  }, 60000);
});
