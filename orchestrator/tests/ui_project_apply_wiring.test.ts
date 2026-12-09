/**
 * Permanent wiring suite of the browser UI v8 Project apply panel: the
 * fake-DOM harness boots the shipped `app.js` and drives the production
 * call chains (run selection -> inspect -> the automatic changes load
 * -> eligibility -> Review -> Confirm -> the gated POST -> the applied
 * reload -> the record removal; recovery on re-selection; lost
 * responses; stale refusals) with an instrumented fetch, the real
 * endpoint documents and a controllable in-memory storage.
 */
import { describe, expect, test } from "bun:test";
import { APPLY_RECORD_STORAGE_PREFIX } from "../ui/app.js";
import {
  createUiHarness,
  jsonResponse,
  projectsDocument,
  runDocument,
  runsPageDocument,
} from "./ui_dom_harness.ts";

const OBS = "a".repeat(64);
const OBS2 = "b".repeat(64);

const fileNode = (overrides: Record<string, unknown> = {}): Record<string, unknown> => ({
  kind: "regular_file",
  mode: 0o644,
  byte_count: 8,
  sha256: "c".repeat(64),
  multiple_links: false,
  ...overrides,
});

function changesPage(options: {
  readonly runId?: string;
  readonly revision?: number;
  readonly observation?: string;
  readonly entries?: Array<Record<string, unknown>>;
  readonly summaryOverrides?: Record<string, number>;
}): Record<string, unknown> {
  const entries = options.entries ?? [];
  const counts: Record<string, number> = {};
  for (const entry of entries) {
    counts[entry["change"] as string] = (counts[entry["change"] as string] ?? 0) + 1;
    counts[entry["source_relation"] as string] = (counts[entry["source_relation"] as string] ?? 0) + 1;
  }
  const summary = {
    total: entries.length,
    added: 0, deleted: 0, content_modified: 0, mode_modified: 0,
    content_and_mode_modified: 0, symlink_target_modified: 0, type_changed: 0,
    matches_baseline: 0, matches_result: 0, diverged: 0,
    ...counts,
    ...(options.summaryOverrides ?? {}),
  };
  return {
    schema_version: 1,
    kind: "project_changes",
    run_id: options.runId ?? "run-a",
    revision: options.revision ?? 12,
    observation: options.observation ?? OBS,
    summary,
    changes: entries,
    next_after: null,
  };
}

const pendingEntry = (path: string): Record<string, unknown> => ({
  index: 1,
  path,
  change: "content_modified",
  source_relation: "matches_baseline",
  baseline: fileNode(),
  result: fileNode({ sha256: "d".repeat(64) }),
});

const presentEntry = (path: string, index: number): Record<string, unknown> => ({
  index,
  path,
  change: "mode_modified",
  source_relation: "matches_result",
  baseline: fileNode(),
  result: fileNode(),
});

function operationDocument(status: string, overrides: Record<string, unknown> = {}): Record<string, unknown> {
  return {
    schema_version: 1,
    kind: "project_apply_operation",
    run_id: "run-a",
    apply_id: OBS,
    project_id: "project-a",
    observation: OBS,
    revision: 17,
    status,
    completed_step_count: 0,
    total_step_count: 3,
    ...overrides,
  };
}

interface ApplyPlan {
  /** The documents the operation POST returns, in order. */
  readonly posts?: Array<Record<string, unknown>>;
  /** The documents the operation GET returns, in order. */
  readonly gets?: Array<Record<string, unknown>>;
  /** The changes pages, in request order. */
  readonly changes?: Array<Record<string, unknown>>;
  /** When true the apply POST throws after being recorded. */
  readonly lostPost?: boolean;
  readonly projectsApply?: boolean;
  /** The sequential `/v1/projects` discovery documents (a parser-failing
   * document keeps the previously applied model — the shipped
   * loadProjects failure semantics the card must honor). */
  readonly projectsDocuments?: Array<Record<string, unknown>>;
  /** The sequential `/v1/runs` documents (Refresh consumes [0], Load
   * more [1]; a parser-failing document keeps the previous runs model). */
  readonly runsDocuments?: Array<Record<string, unknown>>;
  /** The inspect GETs to observe. */
  readonly inspectFailRun?: string;
  /** When set, every `/v1/runs` response at page index >= this value
   * waits on `runsGate.promise` (a held Load more response). */
  readonly runsHoldFrom?: number;
  readonly runsGate?: { readonly promise: Promise<void> };
  readonly runStatus?: string;
  /** When set, a POST marked `hold: true` waits on this gate. */
  readonly postGate?: { readonly promise: Promise<void> };
}

function makeFetch(plan: ApplyPlan = {}) {
  const changesGets: string[] = [];
  const runsGets: string[] = [];
  const applyPosts: Array<{ path: string; body: string }> = [];
  const applyGets: string[] = [];
  const inspectGets: string[] = [];
  const runMutationPosts: string[] = [];
  const changesSeq = { index: 0 };
  const applyPostSeq = { index: 0 };
  const applyGetSeq = { index: 0 };
  const projectsSeq = { index: 0 };
  const runsSeq = { index: 0 };
  const postGate = plan.postGate ?? null;
  const capability = plan.projectsApply ?? false;
  const fetchImpl = async (path: string, init?: RequestInit): Promise<Response> => {
    const method = init !== undefined && typeof init.method === "string" ? init.method : "GET";
    if (method === "POST") {
      if (path.includes("/project-applies/")) {
        applyPosts.push({ path, body: String(init?.body ?? "") });
        if (plan.lostPost === true) {
          throw new Error("network gone");
        }
        const plans = plan.posts ?? [];
        const current = plans[applyPostSeq.index] ?? plans[plans.length - 1];
        applyPostSeq.index += 1;
        if (current === undefined) {
          return jsonResponse({ schema_version: 1, kind: "error", layer: "request", reason: "project_apply_disabled" });
        }
        if (current["hold"] === true) {
          await postGate?.promise;
          const { hold: _hold, ...document } = current;
          return jsonResponse(document);
        }
        return jsonResponse(current);
      }
      runMutationPosts.push(path);
      return jsonResponse({
        schema_version: 1,
        kind: "command_result",
        run_id: "run-a",
        outcome: "succeeded",
        exit_code: 0,
      });
    }
    if (path === "/v1/projects") {
      const projects = plan.projectsDocuments;
      const current =
        projects === undefined
          ? {
              schema_version: 2,
              kind: "projects",
              projects: [{ id: "project-a", input_roots: [{ id: "tasks" }], project_apply: capability }],
            }
          : projects[projectsSeq.index] ?? projects[projects.length - 1];
      projectsSeq.index += 1;
      return jsonResponse(current ?? { schema_version: 1, kind: "error", layer: "registry", reason: "invalid_registry" });
    }
    if (path === "/v1/runs" || path.startsWith("/v1/runs?")) {
      const runs = plan.runsDocuments;
      const current =
        runs === undefined
          ? runsPageDocument(["run-a", "run-b"])
          : runs[runsSeq.index] ?? runs[runs.length - 1];
      const pageIndex = runsSeq.index;
      runsSeq.index += 1;
      runsGets.push(path);
      if (plan.runsHoldFrom !== undefined && pageIndex >= plan.runsHoldFrom && path.includes("after=")) {
        await plan.runsGate?.promise;
      }
      return jsonResponse(current ?? { schema_version: 1, kind: "error", layer: "registry", reason: "invalid_registry" });
    }
    if (path.includes("/project-applies/")) {
      applyGets.push(path);
      const plans = plan.gets ?? [];
      const current = plans[applyGetSeq.index] ?? plans[plans.length - 1];
      applyGetSeq.index += 1;
      if (current === undefined) {
        return jsonResponse({ schema_version: 1, kind: "error", layer: "request", reason: "project_apply_not_found" });
      }
      return jsonResponse(current);
    }
    if (/^\/v1\/runs\/run-[ab]\/changes/.test(path)) {
      changesGets.push(path);
      const runId = /^\/v1\/runs\/(run-[ab])\//.exec(path)?.[1] ?? "run-a";
      const plans = plan.changes ?? [];
      const current = plans[changesSeq.index] ?? plans[plans.length - 1];
      changesSeq.index += 1;
      if (current === undefined) {
        return jsonResponse({ schema_version: 1, kind: "error", layer: "binding", reason: "binding_not_found" });
      }
      return jsonResponse({ ...current, run_id: runId });
    }
    const match = /^\/v1\/runs\/(run-[ab])$/.exec(path);
    if (match !== null) {
      if (plan.inspectFailRun !== undefined && match[1] === plan.inspectFailRun) {
        inspectGets.push(path);
        return jsonResponse({ schema_version: 1, kind: "error", layer: "request", reason: "internal_error" });
      }
      inspectGets.push(path);
      return jsonResponse(runDocument(match[1] ?? "run-a", 12, plan.runStatus ?? "succeeded", { kind: "succeeded", terminalStateId: "done" }));
    }
    if (/^\/v1\/runs\/run-[ab]\/events\?/.test(path)) {
      return jsonResponse({ schema_version: 1, kind: "events", run_id: "run-a", revision: 12, events: [], next_after: null });
    }
    if (/^\/v1\/runs\/run-[ab]\/logs/.test(path)) {
      return jsonResponse({ schema_version: 1, kind: "worker_logs", run_id: "run-a", revision: 12, logs: [] });
    }
    throw new Error(`unexpected fetch path: ${path}`);
  };
  return { fetchImpl, changesGets, applyPosts, applyGets, inspectGets, runMutationPosts, runsGets };
}

function applyPostAt(wire: ReturnType<typeof makeFetch>, index: number): { path: string; body: string } {
  const entry = wire.applyPosts[index];
  if (entry === undefined) throw new Error(`missing apply post at index ${index}`);
  return entry;
}

const wait = (ms = 20): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

async function bootWith(plan: ApplyPlan = {}, storage?: Map<string, string>) {
  const wire = makeFetch(plan);
  const harness = await createUiHarness({ fetchImpl: wire.fetchImpl, storage });
  harness.click("refresh-projects");
  await wait();
  harness.click("refresh-runs");
  await wait();
  return { harness, wire };
}

async function selectTerminalRun(harness: Awaited<ReturnType<typeof createUiHarness>>): Promise<void> {
  harness.clickRunInspect(0);
  await wait();
}

describe("project apply wiring: eligibility and the review confirmation", () => {
  test("capability false keeps the review control hidden with zero apply traffic", async () => {
    const { harness, wire } = await bootWith({ changes: [changesPage({ entries: [pendingEntry("a.txt")] })] });
    await selectTerminalRun(harness);
    await wait();
    expect(harness.applyButtonState("project-apply-review").hidden).toBe(true);
    expect(wire.applyPosts).toHaveLength(0);
    expect(wire.applyGets).toHaveLength(0);
    harness.dispose();
  });

  test("a terminal run with a fully loaded pending snapshot shows the review control", async () => {
    const { harness, wire } = await bootWith({
      projectsApply: true,
      changes: [changesPage({ entries: [pendingEntry("a.txt"), presentEntry("b.txt", 2)] })],
    });
    await selectTerminalRun(harness);
    await wait();
    expect(wire.changesGets.length).toBeGreaterThanOrEqual(1);
    expect(harness.applyButtonState("project-apply-review").hidden).toBe(false);
    expect(wire.applyPosts).toHaveLength(0);
    harness.dispose();
  });

  test("the first review press shows the inline confirmation with zero POST", async () => {
    const { harness, wire } = await bootWith({
      projectsApply: true,
      changes: [changesPage({ entries: [pendingEntry("a.txt")] })],
    });
    await selectTerminalRun(harness);
    await wait();
    harness.click("project-apply-review");
    await wait();
    expect(harness.applyConfirmationVisible()).toBe(true);
    const details = harness.applyConfirmation();
    expect(details).toContain("run-a");
    expect(details).toContain(OBS);
    expect(details).toContain("1 pending");
    expect(details).toContain("the registered project will be modified");
    expect(details).toContain("not whole-tree atomic");
    expect(details).toContain("IDE or git writers");
    expect(wire.applyPosts).toHaveLength(0);
    // cancel: zero effects
    harness.click("project-apply-cancel");
    await wait();
    expect(harness.applyConfirmationVisible()).toBe(false);
    expect(wire.applyPosts).toHaveLength(0);
    harness.dispose();
  });

  test("a partially loaded snapshot keeps the apply disabled", async () => {
    const entries = Array.from({ length: 3 }, (_, index) => presentEntry(`f${index}.txt`, index + 1));
    const { harness } = await bootWith({
      projectsApply: true,
      changes: [{ ...changesPage({ entries }), next_after: 3 }],
    });
    await selectTerminalRun(harness);
    await wait();
    expect(harness.applyButtonState("project-apply-review").hidden).toBe(true);
    harness.dispose();
  });

  test("a diverged snapshot keeps the apply disabled", async () => {
    const { harness } = await bootWith({
      projectsApply: true,
      changes: [changesPage({ entries: [pendingEntry("a.txt")], summaryOverrides: { diverged: 1 } })],
    });
    await selectTerminalRun(harness);
    await wait();
    expect(harness.applyButtonState("project-apply-review").hidden).toBe(true);
    harness.dispose();
  });

  test("a snapshot without pending changes keeps the apply disabled", async () => {
    const { harness } = await bootWith({
      projectsApply: true,
      changes: [changesPage({ entries: [presentEntry("b.txt", 1)] })],
    });
    await selectTerminalRun(harness);
    await wait();
    expect(harness.applyButtonState("project-apply-review").hidden).toBe(true);
    harness.dispose();
  });
});

describe("project apply wiring: the confirm POST and the applied reload", () => {
  test("confirm writes the recovery record before exactly one POST and shows the status", async () => {
    const storage = new Map<string, string>();
    const { harness, wire } = await bootWith(
      {
        projectsApply: true,
        changes: [
          changesPage({ entries: [pendingEntry("a.txt")] }),
          changesPage({ entries: [presentEntry("a.txt", 1)], observation: OBS2, summaryOverrides: { matches_result: 1 } }),
        ],
        posts: [operationDocument("applying")],
      },
      storage,
    );
    await selectTerminalRun(harness);
    await wait();
    harness.click("project-apply-review");
    await wait();
    harness.click("project-apply-confirm");
    await wait();
    expect(wire.applyPosts).toHaveLength(1);
    expect(applyPostAt(wire, 0).path).toBe(`/v1/runs/run-a/project-applies/${OBS}`);
    expect(JSON.parse(applyPostAt(wire, 0).body)).toEqual({ schema_version: 1, observation: OBS });
    expect(storage.get(`${APPLY_RECORD_STORAGE_PREFIX}run-a`)).toBe(
      JSON.stringify({ schema_version: 1, run_id: "run-a", apply_id: OBS, observation: OBS }),
    );
    expect(harness.applyStatus()).toContain("applying");
    harness.dispose();
  });

  test("an applied POST triggers exactly one explicit changes reload and removes the record", async () => {
    const storage = new Map<string, string>();
    const { harness, wire } = await bootWith(
      {
        projectsApply: true,
        changes: [
          changesPage({ entries: [pendingEntry("a.txt")] }),
          changesPage({ entries: [presentEntry("a.txt", 1)], observation: OBS2, summaryOverrides: { matches_result: 1 } }),
        ],
        posts: [operationDocument("applied")],
      },
      storage,
    );
    await selectTerminalRun(harness);
    await wait();
    harness.click("project-apply-review");
    await wait();
    harness.click("project-apply-confirm");
    await wait();
    // the explicit reload ran exactly once more (two changes GETs total)
    // and the confirming snapshot removed the record back to idle
    expect(wire.changesGets).toHaveLength(2);
    expect(wire.changesGets[1]).toBe(`/v1/runs/run-a/changes?after=0&limit=100`);
    expect(storage.has(`${APPLY_RECORD_STORAGE_PREFIX}run-a`)).toBe(false);
    expect(harness.applyStatus()).toBe("");
    expect(harness.applyMeta()).toBe("");
    harness.dispose();
  });

  test("a failed reload after applied keeps the applied status and the record", async () => {
    const storage = new Map<string, string>();
    const { harness, wire } = await bootWith(
      {
        projectsApply: true,
        changes: [
          changesPage({ entries: [pendingEntry("a.txt")] }),
          { schema_version: 1, kind: "error", layer: "transport", reason: "network_error" },
        ],
        posts: [operationDocument("applied")],
      },
      storage,
    );
    await selectTerminalRun(harness);
    await wait();
    harness.click("project-apply-review");
    await wait();
    harness.click("project-apply-confirm");
    await wait();
    expect(harness.applyStatus()).toContain("applied");
    expect(storage.has(`${APPLY_RECORD_STORAGE_PREFIX}run-a`)).toBe(true);
    void wire;
    harness.dispose();
  });

  test("a lost POST response shows network_unknown and the retry reuses the identity", async () => {
    const storage = new Map<string, string>();
    const { harness, wire } = await bootWith(
      {
        projectsApply: true,
        lostPost: true,
        changes: [changesPage({ entries: [pendingEntry("a.txt")] })],
      },
      storage,
    );
    await selectTerminalRun(harness);
    await wait();
    harness.click("project-apply-review");
    await wait();
    harness.click("project-apply-confirm");
    await wait();
    expect(harness.applyStatus()).toContain("unknown");
    expect(wire.applyPosts).toHaveLength(1);
    harness.click("project-apply-retry");
    await wait();
    expect(wire.applyPosts).toHaveLength(2);
    expect(applyPostAt(wire, 1).path).toBe(`/v1/runs/run-a/project-applies/${OBS}`);
    harness.dispose();
  });

  test("a stale refusal clears the confirmation and the provably uncreated record", async () => {
    const storage = new Map<string, string>();
    const { harness, wire } = await bootWith(
      {
        projectsApply: true,
        changes: [changesPage({ entries: [pendingEntry("a.txt")] })],
        posts: [{ schema_version: 1, kind: "error", layer: "request", reason: "stale_observation" }],
      },
      storage,
    );
    await selectTerminalRun(harness);
    await wait();
    harness.click("project-apply-review");
    await wait();
    harness.click("project-apply-confirm");
    await wait();
    expect(harness.applyStatus()).toContain("stale_observation");
    expect(storage.has(`${APPLY_RECORD_STORAGE_PREFIX}run-a`)).toBe(false);
    expect(wire.changesGets).toHaveLength(1);
    harness.dispose();
  });

  test("a double confirm creates exactly one POST", async () => {
    const storage = new Map<string, string>();
    const { harness, wire } = await bootWith(
      {
        projectsApply: true,
        changes: [changesPage({ entries: [pendingEntry("a.txt")] })],
        posts: [operationDocument("applying")],
      },
      storage,
    );
    await selectTerminalRun(harness);
    await wait();
    harness.click("project-apply-review");
    await wait();
    harness.click("project-apply-confirm");
    harness.click("project-apply-confirm");
    await wait();
    expect(wire.applyPosts).toHaveLength(1);
    harness.dispose();
  });

  test("the mutation gate serializes the apply against run mutations", async () => {
    let gateResolve: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      gateResolve = resolve;
    });
    const storage = new Map<string, string>();
    const { harness, wire } = await bootWith(
      {
        projectsApply: true,
        changes: [changesPage({ entries: [pendingEntry("a.txt")] })],
        posts: [{ ...operationDocument("applying"), hold: true }],
        postGate: { promise: gate },
      },
      storage,
    );
    await selectTerminalRun(harness);
    await wait();
    harness.element("submit-run").className = "mutation-control";
    harness.element("project-apply-review").className = "mutation-control";
    harness.click("project-apply-review");
    await wait();
    harness.click("project-apply-confirm");
    await wait();
    // while the apply POST is unsettled the run mutation controls are
    // disabled by the shared control set
    expect(harness.element("submit-run").disabled).toBe(true);
    expect(harness.element("project-apply-review").disabled).toBe(true);
    expect(wire.applyPosts).toHaveLength(1);
    gateResolve();
    await wait();
    expect(harness.element("submit-run").disabled).toBe(false);
    expect(harness.applyStatus()).toContain("Operation applying");
    harness.dispose();
  });
});

describe("project apply wiring: recovery on load and selection changes", () => {
  test("an existing record triggers exactly one operation GET after the changes load", async () => {
    const storage = new Map<string, string>();
    storage.set(
      `${APPLY_RECORD_STORAGE_PREFIX}run-a`,
      JSON.stringify({ schema_version: 1, run_id: "run-a", apply_id: OBS, observation: OBS }),
    );
    const { harness, wire } = await bootWith(
      {
        projectsApply: true,
        changes: [changesPage({ entries: [pendingEntry("a.txt")] })],
        gets: [operationDocument("recovery_required")],
      },
      storage,
    );
    await selectTerminalRun(harness);
    await wait();
    expect(wire.applyGets).toHaveLength(1);
    expect(wire.applyGets[0]).toBe(`/v1/runs/run-a/project-applies/${OBS}`);
    expect(wire.applyPosts).toHaveLength(0);
    expect(harness.applyStatus()).toContain("recovery");
    // the explicit continuation POSTs the same identity
    harness.click("project-apply-continue");
    await wait();
    expect(wire.applyPosts).toHaveLength(1);
    expect(JSON.parse(applyPostAt(wire, 0).body)).toEqual({ schema_version: 1, observation: OBS });
    harness.dispose();
  });

  test("a lost durable operation shows the 404 and keeps the record", async () => {
    const storage = new Map<string, string>();
    storage.set(
      `${APPLY_RECORD_STORAGE_PREFIX}run-a`,
      JSON.stringify({ schema_version: 1, run_id: "run-a", apply_id: OBS, observation: OBS }),
    );
    const { harness, wire } = await bootWith(
      {
        projectsApply: true,
        changes: [changesPage({ entries: [pendingEntry("a.txt")] })],
        gets: [],
      },
      storage,
    );
    await selectTerminalRun(harness);
    await wait();
    expect(harness.applyStatus()).toContain("project_apply_not_found");
    expect(storage.has(`${APPLY_RECORD_STORAGE_PREFIX}run-a`)).toBe(true);
    void wire;
    harness.dispose();
  });

  test("a selection change preserves the record and drops the late response", async () => {
    const storage = new Map<string, string>();
    const { harness, wire } = await bootWith(
      {
        projectsApply: true,
        changes: [changesPage({ entries: [pendingEntry("a.txt")] })],
        posts: [operationDocument("applying")],
      },
      storage,
    );
    await selectTerminalRun(harness);
    await wait();
    harness.click("project-apply-review");
    await wait();
    harness.click("project-apply-confirm");
    harness.clickRunInspect(1);
    await wait();
    expect(storage.has(`${APPLY_RECORD_STORAGE_PREFIX}run-a`)).toBe(true);
    expect(harness.applyStatus()).not.toContain("applying");
    void wire;
    harness.dispose();
  });
});

describe("project apply wiring: the S8 capability card", () => {
  test("capability false renders the generic unavailable card with zero apply traffic", async () => {
    const { harness, wire } = await bootWith({});
    await selectTerminalRun(harness);
    await wait();
    expect(harness.applyCapabilityText()).toBe("Unavailable in effective configuration");
    expect(harness.applyCapabilityRendered()).toBe(true);
    expect(wire.applyPosts).toHaveLength(0);
    expect(wire.applyGets).toHaveLength(0);
    harness.dispose();
  });

  test("capability true renders the available card", async () => {
    const { harness, wire } = await bootWith({ projectsApply: true });
    await selectTerminalRun(harness);
    await wait();
    expect(harness.applyCapabilityText()).toBe("Available in effective configuration");
    expect(harness.applyCapabilityRendered()).toBe(true);
    expect(wire.applyPosts).toHaveLength(0);
    harness.dispose();
  });

  test("a run whose project is not available keeps the card hidden", async () => {
    const { harness } = await bootWith({
      projectsApply: true,
      runsDocuments: [runsPageDocument(["run-a", "run-b"], "project-a", false)],
    });
    await selectTerminalRun(harness);
    await wait();
    expect(harness.applyCapabilityRendered()).toBe(false);
    expect(harness.applyCapabilityText()).toBe("");
    harness.dispose();
  });

  test("a run bound to a project outside discovery keeps the card hidden", async () => {
    const { harness } = await bootWith({
      projectsApply: true,
      runsDocuments: [runsPageDocument(["run-a", "run-b"], "project-z", true)],
    });
    await selectTerminalRun(harness);
    await wait();
    expect(harness.applyCapabilityRendered()).toBe(false);
    expect(harness.applyCapabilityText()).toBe("");
    harness.dispose();
  });

  test("a failed first discovery load keeps the card hidden", async () => {
    const { harness, wire } = await bootWith({
      projectsDocuments: [{ schema_version: 1, kind: "error", layer: "registry", reason: "invalid_registry" }],
    });
    await selectTerminalRun(harness);
    await wait();
    expect(harness.applyCapabilityRendered()).toBe(false);
    expect(harness.applyCapabilityText()).toBe("");
    expect(wire.applyGets).toHaveLength(0);
    harness.dispose();
  });

  test("a failed discovery refresh retains the last applied model's claim", async () => {
    const { harness } = await bootWith({
      projectsDocuments: [
        projectsDocument(true),
        { schema_version: 1, kind: "error", layer: "registry", reason: "invalid_registry" },
      ],
    });
    await selectTerminalRun(harness);
    await wait();
    harness.click("refresh-projects");
    await wait();
    expect(harness.applyCapabilityText()).toBe("Available in effective configuration");
    harness.dispose();
  });

  test("a discovery flip to project_apply false updates the claim through loadProjects", async () => {
    const { harness } = await bootWith({
      projectsDocuments: [projectsDocument(true), projectsDocument(false)],
    });
    await selectTerminalRun(harness);
    await wait();
    expect(harness.applyCapabilityText()).toBe("Available in effective configuration");
    harness.click("refresh-projects");
    await wait();
    expect(harness.applyCapabilityText()).toBe("Unavailable in effective configuration");
    harness.dispose();
  });

  test("a runs refresh that flips project_available false clears the claim after a Refresh", async () => {
    const { harness } = await bootWith({
      projectsApply: true,
      runsDocuments: [runsPageDocument(["run-a", "run-b"], "project-a", true), runsPageDocument(["run-a", "run-b"], "project-a", false)],
    });
    await selectTerminalRun(harness);
    await wait();
    expect(harness.applyCapabilityText()).toBe("Available in effective configuration");
    harness.click("refresh-runs");
    await wait();
    expect(harness.applyCapabilityRendered()).toBe(false);
    expect(harness.applyCapabilityText()).toBe("");
    harness.dispose();
  });

  test("a load-more publish keeps the published claim unchanged and the card stable", async () => {
    const { harness } = await bootWith({
      projectsApply: true,
      runsDocuments: [
        { ...runsPageDocument(["run-a"]), next_after: "run-b" },
        { ...runsPageDocument(["run-a", "run-b"], "project-a", true) },
      ],
    });
    await selectTerminalRun(harness);
    await wait();
    expect(harness.applyCapabilityText()).toBe("Available in effective configuration");
    harness.click("load-more");
    await wait();
    // The load-more path exercises the same shared renderRuns publish:
    // an unchanged authority keeps the published claim exactly as it
    // was (no flicker to hidden and back).
    expect(harness.applyCapabilityText()).toBe("Available in effective configuration");
    expect(harness.applyCapabilityRendered()).toBe(true);
    harness.dispose();
  });

  test("a load-more re-delivery of a flipped duplicate keeps the shipped first-match authority", async () => {
    const { harness } = await bootWith({
      projectsApply: true,
      runsDocuments: [
        { ...runsPageDocument(["run-a"]), next_after: "run-b" },
        { schema_version: 1, kind: "runs", runs: [ { run_id: "run-a", project_id: "project-a", project_available: false }, { run_id: "run-b", project_id: "project-a", project_available: true } ], next_after: null },
      ],
    });
    await selectTerminalRun(harness);
    await wait();
    expect(harness.applyCapabilityText()).toBe("Available in effective configuration");
    harness.click("load-more");
    await wait();
    // The shipped runs model accumulates pages and `authorityFor`
    // resolves the first matching entry; a flipped duplicate in a later
    // page therefore does not retire the claim. S8 changes no shipped
    // runs semantics: the card renders exactly what the applied model
    // resolves (this pin documents the reachable load-more contract;
    // the retire pin is the Refresh flip above).
    expect(harness.applyCapabilityText()).toBe("Available in effective configuration");
    expect(harness.applyCapabilityRendered()).toBe(true);
    harness.dispose();
  });

  test("inspecting a run newly published by load-more with a flipped entry renders no claim", async () => {
    const { harness } = await bootWith({
      projectsApply: true,
      runsDocuments: [
        { ...runsPageDocument(["run-a"]), next_after: "run-b" },
        { schema_version: 1, kind: "runs", runs: [ { run_id: "run-b", project_id: "project-a", project_available: false } ], next_after: null },
      ],
    });
    await selectTerminalRun(harness);
    await wait();
    expect(harness.applyCapabilityText()).toBe("Available in effective configuration");
    harness.click("load-more");
    await wait();
    // run-b is a NEW runs entry published by the load-more path; its
    // own unavailable flag is authoritative from publication on:
    // inspecting it renders no claim.
    // (the rows after load-more are run-a then run-b; index 1 is run-b)
    harness.clickRunInspect(1);
    await wait();
    expect(harness.applyCapabilityRendered()).toBe(false);
    expect(harness.applyCapabilityText()).toBe("");
    harness.dispose();
  });

  test("a runs refresh with unchanged authority renders the stable claim", async () => {
    const { harness } = await bootWith({
      projectsApply: true,
      runsDocuments: [runsPageDocument(["run-a", "run-b"])],
    });
    await selectTerminalRun(harness);
    await wait();
    expect(harness.applyCapabilityText()).toBe("Available in effective configuration");
    harness.click("refresh-runs");
    await wait();
    expect(harness.applyCapabilityText()).toBe("Available in effective configuration");
    expect(harness.applyCapabilityRendered()).toBe(true);
    harness.dispose();
  });

  test("a stored recovery record still issues the recovery GET with the card unavailable", async () => {
    const storage = new Map<string, string>([
      [`${APPLY_RECORD_STORAGE_PREFIX}run-a`, JSON.stringify({ schema_version: 1, run_id: "run-a", apply_id: OBS, observation: OBS })],
    ]);
    const { harness, wire } = await bootWith(
      {
        changes: [changesPage({ entries: [pendingEntry("a.txt")] })],
        gets: [operationDocument("applying", { completed_step_count: 1 })],
      },
      storage,
    );
    await selectTerminalRun(harness);
    await wait();
    expect(wire.applyGets).toHaveLength(1);
    expect(harness.applyCapabilityText()).toBe("Unavailable in effective configuration");
    expect(harness.applyMeta()).toContain("steps");
    harness.dispose();
  });

  test("selecting another run clears the published card immediately", async () => {
    const { harness } = await bootWith({ projectsApply: true });
    await selectTerminalRun(harness);
    await wait();
    expect(harness.applyCapabilityText()).toBe("Available in effective configuration");
    harness.clickRunInspect(1);
    // the synchronous selection window: no wait, no inspect response yet
    expect(harness.applyCapabilityRendered()).toBe(false);
    expect(harness.applyCapabilityText()).toBe("");
    // settle the new selection's inspect before dispose (the pin above
    // is asserted synchronously; the applied response re-renders the
    // new run's own card and is covered by the next test)
    await wait();
    harness.dispose();
  });

  test("a failed inspect of the new run keeps the previous claim cleared", async () => {
    const { harness } = await bootWith({ projectsApply: true, inspectFailRun: "run-b" });
    await selectTerminalRun(harness);
    await wait();
    expect(harness.applyCapabilityText()).toBe("Available in effective configuration");
    harness.clickRunInspect(1);
    await wait();
    expect(harness.applyCapabilityRendered()).toBe(false);
    expect(harness.applyCapabilityText()).toBe("");
    harness.dispose();
  });

  test("the applied inspect of the newly selected run renders that run's card", async () => {
    const { harness } = await bootWith({
      projectsApply: true,
      runsDocuments: [{ ...runsPageDocument(["run-a", "run-b"]), next_after: null }],
    });
    await selectTerminalRun(harness);
    await wait();
    harness.clickRunInspect(1);
    await wait();
    expect(harness.applyCapabilityRendered()).toBe(true);
    expect(harness.applyCapabilityText()).toBe("Available in effective configuration");
    harness.dispose();
  });
});

describe("project apply wiring: the S8 corrective Load more single-flight contract", () => {
  test("a second Load more click while the first request is in flight sends exactly one GET and applies one page", async () => {
    let releaseRuns: () => void = () => undefined;
    const gate = { promise: new Promise<void>((resolve) => { releaseRuns = resolve; }) };
    const { harness, wire } = await bootWith({
      projectsApply: true,
      runsDocuments: [
        { ...runsPageDocument(["run-a"]), next_after: "run-b" },
        { schema_version: 1, kind: "runs", runs: [{ run_id: "run-a", project_id: "project-a", project_available: true }, { run_id: "run-b", project_id: "project-a", project_available: true }], next_after: null },
      ],
      runsHoldFrom: 1,
      runsGate: gate,
    });
    await selectTerminalRun(harness);
    await wait();
    expect(harness.applyCapabilityText()).toBe("Available in effective configuration");
    harness.click("load-more");
    // the first request is in flight (held); the second click must not
    // send a second GET
    harness.click("load-more");
    releaseRuns();
    await wait();
    try {
      expect(wire.applyGets).toHaveLength(0);
      expect(wire.runsGets.filter((path) => path.includes("after=run-b"))).toHaveLength(1);
      // one page-2 application: run-b appears exactly once in the rows
      const rows = harness.runRows();
      expect(rows.filter((row) => row === "run-b")).toHaveLength(1);
    } finally {
      harness.dispose();
    }
  });

  test("a stale in-flight cursor does not block the refresh's new cursor", async () => {
    let releaseRuns: () => void = () => undefined;
    const gate = { promise: new Promise<void>((resolve) => { releaseRuns = resolve; }) };
    const { harness, wire } = await bootWith({
      projectsApply: true,
      runsDocuments: [
        { ...runsPageDocument(["run-a"]), next_after: "run-b" },
        // the held original Load more request (cursor run-b)
        { schema_version: 1, kind: "runs", runs: [{ run_id: "run-b", project_id: "project-a", project_available: true }], next_after: null },
        // the Refresh page: a new model with a NON-null cursor run-c
        { ...runsPageDocument(["run-a", "run-b"], "project-a", true), next_after: "run-c" },
        // the page the new cursor requests until the release of A
        { schema_version: 1, kind: "runs", runs: [{ run_id: "run-c", project_id: "project-a", project_available: true }], next_after: null },
      ],
      runsHoldFrom: 1,
      runsGate: gate,
    });
    await selectTerminalRun(harness);
    await wait();
    expect(harness.applyCapabilityText()).toBe("Available in effective configuration");
    harness.click("load-more");
    harness.click("refresh-runs");
    await wait();
    // the refresh installed cursor run-c; the new press must reach the
    // wire BEFORE the held run-b request completes
    harness.click("load-more");
    releaseRuns();
    await wait();
    try {
      expect(wire.runsGets.filter((path) => path.includes("after=run-b"))).toHaveLength(1);
      expect(wire.runsGets.filter((path) => path.includes("after=run-c"))).toHaveLength(1);
      // B applied exactly once; the released A response stayed
      // byte-inert (no duplicated run-b, no extra rows)
      const rows = harness.runRows();
      expect(rows.filter((row) => row === "run-b")).toHaveLength(1);
      expect(rows.filter((row) => row === "run-c")).toHaveLength(1);
      expect(harness.applyCapabilityText()).toBe("Available in effective configuration");
      expect(harness.element("load-more").hidden).toBe(true);
    } finally {
      harness.dispose();
    }
  });

  test("a held Load more response that loses the refresh race is byte-inert", async () => {
    let releaseRuns: () => void = () => undefined;
    const gate = { promise: new Promise<void>((resolve) => { releaseRuns = resolve; }) };
    const { harness } = await bootWith({
      projectsApply: true,
      runsDocuments: [
        { ...runsPageDocument(["run-a"]), next_after: "run-b" },
        // the late Load more page (held; consumed while the request is
        // in flight) that the refresh already superseded
        { schema_version: 1, kind: "runs", runs: [{ run_id: "run-b", project_id: "project-a", project_available: true }], next_after: null },
        // the Refresh page: a full rebuild with a null cursor
        { ...runsPageDocument(["run-a", "run-b"], "project-a", true), next_after: null },
      ],
      runsHoldFrom: 1,
      runsGate: gate,
    });
    await selectTerminalRun(harness);
    await wait();
    expect(harness.applyCapabilityText()).toBe("Available in effective configuration");
    harness.click("load-more");
    harness.click("refresh-runs");
    await wait();
    releaseRuns();
    await wait();
    try {
      // the late page must not apply: the rows stay the Refresh rebuild
      // (run-a, run-b) with no second run-b appended
      const rows = harness.runRows();
      expect(rows.filter((row) => row === "run-b")).toHaveLength(1);
      // the refresh page's null cursor hid the Load more control
      expect(harness.element("load-more").hidden).toBe(true);
      expect(harness.applyCapabilityText()).toBe("Available in effective configuration");
    } finally {
      harness.dispose();
    }
  });
});

async function flush(): Promise<void> {
  for (let index = 0; index < 6; index += 1) {
    await Promise.resolve();
  }
}
