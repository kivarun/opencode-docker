/**
 * Dedicated HTTP integration of the S5 comparison OWNER: the real
 * identity and execution-bindings documents of the compare-fixture run
 * (real CLI subprocess over the loopback service) are parsed and merged
 * through the shipped `app.js`, the merged state is derived through the
 * real `deriveLifecycleHistory`, and the result is fed to the production
 * comparison owner `deriveIterationComparison` — whose exact sides,
 * decision outcomes and task membership are asserted through that owner
 * itself. The test never reimplements the comparison grouping as its own
 * oracle, and pagination follows `document.nextAfter` exclusively.
 *
 * This file is deliberately SEPARATE from
 * `control_plane_ui_lifecycle_history.test.ts` (whose ih6 stays the
 * producer/placement preservation test): the owner export does not exist
 * yet, so this file fails at import until the production increment lands
 * — and that failure stays isolated to this file.
 */
import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { lstatSync, mkdirSync, mkdtempSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { mkdir, writeFile } from "node:fs/promises";
import { request as httpRequest } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  applyBindingsPage,
  applyIdentityPage,
  createLifecycleHistoryState,
  deriveIterationComparison,
  deriveLifecycleHistory,
  parseExecutionBindingsDocument,
  parseIdentityDocument,
  type UiLifecycleHistoryState,
} from "../ui/app.js";
import { lifecycleCompareCommands } from "./pipeline_v2_commit_history_compare_fixture.ts";
import { E2E_YAML } from "./pipeline_v2_events_fixture.ts";
import { startControlPlaneHttpService, type RunningControlPlaneHttpService } from "../src/control_plane/http_server.ts";
import { ControlPlaneRunBindingStore } from "../src/control_plane/run_binding_store.ts";
import { PipelineV2RunStateSink } from "../src/pipeline_v2_state_sink.ts";
import { pipelineV2RunPipelineIdentity } from "../src/pipeline_v2_digest.ts";
import { loadPipelineV2 } from "../src/pipeline_v2.ts";

const CANARY = "uicompareowner";

interface RawResponse {
  readonly status: number;
  readonly body: string;
}

function rawRequest(port: number, method: string, path: string, body?: string): Promise<RawResponse> {
  return new Promise((resolve, reject) => {
    const req = httpRequest(
      { host: "127.0.0.1", port, method, path, headers: { host: `127.0.0.1:${port}`, ...(body !== undefined ? { "content-type": "application/json" } : {}) } },
      (res) => {
        const chunks: Buffer[] = [];
        res.on("data", (chunk: Buffer) => chunks.push(chunk));
        res.on("end", () => resolve({ status: res.statusCode ?? 0, body: Buffer.concat(chunks).toString("utf8") }));
      },
    );
    req.on("error", reject);
    if (body !== undefined) {
      req.write(body);
    }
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

interface ComparisonSide {
  readonly generationIndex: number;
  readonly iterationIndex: number;
  readonly tasks: readonly { taskId: string; taskRevision: number }[];
  readonly decisionOutcomes: readonly (string | null)[];
  readonly grants: readonly { additionalIterations: number }[];
}

interface IterationComparison {
  readonly a: ComparisonSide;
  readonly b: ComparisonSide;
  readonly samePlanRevision: boolean;
}

describe("ui compare HTTP owner: the real endpoints through the production comparison owner", () => {
  const smokeRoot = mkdtempSync(join(tmpdir(), `ui-cmp-${CANARY}-`));
  const stateRoot = join(smokeRoot, "state");
  const credDir = join(smokeRoot, "xdg");
  const projectDir = join(smokeRoot, "project");
  const inputRoot = join(smokeRoot, "inputs");
  const storeRoot = join(smokeRoot, "bindings");
  const registryPath = join(smokeRoot, "registry.json");
  const fixtureRoot = join(import.meta.dir, "..", "fixtures", "control-plane");
  let service: RunningControlPlaneHttpService | null = null;
  let port = 0;
  const runSuffix = Math.random().toString(36).slice(2, 8);
  const runId = `ui-cmp-owner-${runSuffix}`;
  let revision = 0;
  const secrets = [smokeRoot, stateRoot, credDir, inputRoot, "smoke-credential-token", CANARY];

  beforeAll(async () => {
    mkdirSync(stateRoot, { mode: 0o700 });
    mkdirSync(join(credDir, "docker-helper"), { recursive: true, mode: 0o700 });
    writeFileSync(join(credDir, "docker-helper", "credential.token"), "smoke-credential-token", { mode: 0o600 });
    mkdirSync(projectDir, { mode: 0o700 });
    mkdirSync(inputRoot, { mode: 0o700 });
    writeFileSync(join(inputRoot, "task.md"), "UI-CMP-TASK\n", { mode: 0o600 });
    mkdirSync(storeRoot, { mode: 0o700 });
    writeFileSync(
      registryPath,
      JSON.stringify({
        schema_version: 1,
        projects: [
          {
            id: "project-a",
            project_root: projectDir,
            config_root: join(fixtureRoot, "config"),
            pipeline_root: join(fixtureRoot, "bundle"),
            launcher_id: null,
            input_roots: [{ id: "tasks", root: inputRoot }],
          },
        ],
      }),
      { mode: 0o600 },
    );

    // the compare-fixture run written into the service's state root over
    // a real loadable bundle directory, then bound to the registry project
    const bundle = join(smokeRoot, "compare-bundle");
    await mkdir(bundle, { recursive: true });
    await writeFile(join(bundle, "pipeline.yaml"), E2E_YAML.replace("max_transitions: 8", "max_transitions: 32"));
    await mkdir(join(bundle, "prompts"), { recursive: true });
    await writeFile(join(bundle, "prompts", "architect.md"), "PLAN-THE-WORK\n");
    await writeFile(join(bundle, "prompts", "coder.md"), "CODE-THE-TASK\n");
    await mkdir(join(bundle, "schemas"), { recursive: true });
    await writeFile(join(bundle, "schemas", "plan.schema.json"), JSON.stringify({ type: "object" }));
    const pipeline = await loadPipelineV2(bundle);
    const identity = pipelineV2RunPipelineIdentity(pipeline);
    const all = lifecycleCompareCommands();
    const sink = new PipelineV2RunStateSink({ stateRoot, runId });
    for (const command of all) {
      if (command.kind === "create_run") {
        await sink.dispatch({ ...command, runId, pipeline: identity } as never);
        continue;
      }
      await sink.dispatch(command as never);
    }
    revision = sink.snapshot?.revision ?? 0;
    expect(revision).toBeGreaterThan(0);
    const store = await ControlPlaneRunBindingStore.open(storeRoot);
    const claim = await store.claim({ runId, projectId: "project-a" });
    expect(["created", "existing"]).toContain(claim.kind);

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

  async function readIdentityPage(after: number, limit: number): Promise<Record<string, unknown>> {
    const response = await rawRequest(port, "GET", `/v1/runs/${runId}/identity?after=${after}&limit=${limit}&revision=${revision}`);
    expect(response.status).toBe(200);
    return JSON.parse(response.body) as Record<string, unknown>;
  }

  async function readBindingsPage(after: number, limit: number): Promise<Record<string, unknown>> {
    const response = await rawRequest(port, "GET", `/v1/runs/${runId}/execution-bindings?after=${after}&limit=${limit}&revision=${revision}`);
    expect(response.status).toBe(200);
    return JSON.parse(response.body) as Record<string, unknown>;
  }

  /** The real merged streams of the compare-fixture run, paginated
   * exclusively by `document.nextAfter`. */
  async function mergedState(): Promise<UiLifecycleHistoryState> {
    let state: UiLifecycleHistoryState = createLifecycleHistoryState(runId, revision);
    for (let cursor = 0; ; ) {
      const page = await readIdentityPage(cursor, 20);
      expect(page.kind).toBe("identity");
      const document = parseIdentityDocument(page as never, runId);
      state = applyIdentityPage(state, document, cursor) as UiLifecycleHistoryState;
      if (state === null) throw new Error("the pinned identity page must apply");
      if (document.nextAfter === null) break;
      cursor = document.nextAfter;
    }
    for (let cursor = 0; ; ) {
      const page = await readBindingsPage(cursor, 20);
      expect(page.kind).toBe("execution_bindings");
      const document = parseExecutionBindingsDocument(page as never, runId);
      state = applyBindingsPage(state, document, cursor) as UiLifecycleHistoryState;
      if (state === null) throw new Error("the pinned bindings page must apply");
      if (document.nextAfter === null) break;
      cursor = document.nextAfter;
    }
    return state;
  }

  test("the production comparison owner resolves both mandatory pairs through the real HTTP documents", async () => {
    const runTree = join(stateRoot, "pipeline-runs", runId);
    const before = fingerprintTree(runTree);
    const state = await mergedState();
    const derived = deriveLifecycleHistory(state, true) as unknown as {
      complete: boolean;
      error: { reason: string } | null;
    };
    expect(derived.complete).toBe(true);
    expect(derived.error).toBeNull();

    // mandatory pair 1: generation 1 / iteration 1 vs generation 2 / iteration 1
    const pair1 = deriveIterationComparison(derived as never, {
      runId,
      revision,
      a: { generation: 1, iteration: 1 },
      b: { generation: 2, iteration: 1 },
    }) as IterationComparison;
    expect(pair1.a.generationIndex).toBe(1);
    expect(pair1.a.iterationIndex).toBe(1);
    expect(pair1.a.tasks).toEqual([{ taskId: "task-1", taskRevision: 1 }]);
    expect(pair1.a.decisionOutcomes).toEqual(["changes_requested"]);
    // iteration 1 was closed by the +1 grant: the grant belongs to side A
    expect(pair1.a.grants).toEqual([{ additionalIterations: 1 }]);
    expect(pair1.b.generationIndex).toBe(2);
    expect(pair1.b.iterationIndex).toBe(1);
    expect(pair1.b.tasks).toEqual([{ taskId: "task-1", taskRevision: 2 }]);
    expect(pair1.b.decisionOutcomes).toEqual(["accepted"]);
    expect(pair1.b.grants).toEqual([]);
    expect(pair1.samePlanRevision).toBe(false);

    // the reversed pair carries each iteration's content under its own side
    const reversed = deriveIterationComparison(derived as never, {
      runId,
      revision,
      a: { generation: 2, iteration: 1 },
      b: { generation: 1, iteration: 1 },
    }) as IterationComparison;
    expect(reversed.a.tasks).toEqual([{ taskId: "task-1", taskRevision: 2 }]);
    expect(reversed.a.decisionOutcomes).toEqual(["accepted"]);
    expect(reversed.b.tasks).toEqual([{ taskId: "task-1", taskRevision: 1 }]);
    expect(reversed.b.decisionOutcomes).toEqual(["changes_requested"]);
    expect(reversed.samePlanRevision).toBe(false);

    // mandatory pair 2: generation 1 / iteration 1 vs generation 1 / iteration 2
    // (repeated task identity task-1 r1 and repeated outcome
    // changes_requested on both sides — distinguished by execution index)
    const pair2 = deriveIterationComparison(derived as never, {
      runId,
      revision,
      a: { generation: 1, iteration: 1 },
      b: { generation: 1, iteration: 2 },
    }) as IterationComparison;
    expect(pair2.a.tasks).toEqual([{ taskId: "task-1", taskRevision: 1 }]);
    expect(pair2.a.decisionOutcomes).toEqual(["changes_requested"]);
    expect(pair2.a.grants).toEqual([{ additionalIterations: 1 }]);
    expect(pair2.b.tasks).toEqual([{ taskId: "task-1", taskRevision: 1 }]);
    expect(pair2.b.decisionOutcomes).toEqual(["changes_requested"]);
    expect(pair2.b.grants).toEqual([]);

    // the grant of the granted iteration is attributed to its own side only
    const grantPair = deriveIterationComparison(derived as never, {
      runId,
      revision,
      a: { generation: 1, iteration: 1 },
      b: { generation: 1, iteration: 2 },
    }) as { a: ComparisonSide; b: ComparisonSide };
    expect(grantPair.a.grants).toEqual([{ additionalIterations: 1 }]);
    expect(grantPair.b.grants).toEqual([]);

    expectNoLeak(JSON.stringify([pair1, pair2, reversed, grantPair]), secrets);
    expect(fingerprintTree(runTree)).toBe(before);
  }, 60000);
});

function expectNoLeak(text: string, secrets: readonly string[]): void {
  for (const secret of secrets) {
    expect(text.includes(secret)).toBe(false);
  }
}
