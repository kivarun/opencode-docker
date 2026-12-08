/**
 * Permanent wiring suite of the browser UI Review slice (S7): the
 * fake-DOM harness boots the shipped `app.js` and drives the
 * production call chains (run selection -> applied inspect -> the
 * third pinned identity-stream GET -> the completed-stream card render
 * -> the explicit Open press -> the P-2 agent-output chunk GETs -> the
 * streaming decode, the transport retry and the contract failures),
 * with an instrumented fetch and the real endpoint documents. Every
 * test proves the pinned request shapes, the single-flight disable
 * window, the safe text-only render and the isolation from the inspect,
 * events, logs, changes and mutation surfaces.
 */
import { describe, expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import {
  createUiHarness,
  jsonResponse,
  projectsDocument,
  runDocument,
  runsPageDocument,
  type UiHarness,
} from "./ui_dom_harness.ts";

const appSource = readFileSync(join(import.meta.dir, "..", "ui", "app.js"), "utf8");
const htmlSource = readFileSync(join(import.meta.dir, "..", "ui", "index.html"), "utf8");

const RUN = "run-rev-wire";
const sha = (char: string) => char.repeat(64);
const b64 = (text: string) => Buffer.from(text, "utf8").toString("base64");
const OUTPUT_DIGEST = sha("e");
const OUTPUT_BYTES = Buffer.from("accepted report body", "utf8");
const OUTPUT_TEXT = OUTPUT_BYTES.toString("utf8");

const IDENTITY_RECORDS = [
  { record: "execution_agent", index: 2, type: "agent", state_id: "dev_entry", execution_role: "stage", iteration_index: 1, phase: "cleanup_completed", stage_task: null },
  { record: "agent_output", execution_index: 2, id: "report", digest: OUTPUT_DIGEST },
  { record: "execution_agent", index: 5, type: "agent", state_id: "dev_entry", execution_role: "stage", iteration_index: 2, phase: "outputs_accepted", stage_task: null },
  { record: "agent_output", execution_index: 5, id: "plan", digest: sha("7") },
  { record: "execution_decision", index: 3, type: "decision", state_id: "gate", execution_role: "control", iteration_index: null, phase: "evaluated", input_digest: sha("4"), result: { status: "selected", outcome: "continue", decision: "gate", rule_id: "r-continue" } },
  { record: "decision_active_constraint", execution_index: 3, position: 0, id: "hc-1" },
  { record: "execution_decision", index: 6, type: "decision", state_id: "gate", execution_role: "control", iteration_index: null, phase: "evaluated", input_digest: sha("8"), result: { status: "inconsistent_facts", outcome: "inconsistent_facts" } },
  { record: "decision_violated_relation", execution_index: 6, position: 0, id: "fc-1" },
];

interface DeferredRoute {
  readonly promise: Promise<Response>;
  readonly settle: (model: unknown) => void;
}

type DeferredEntry = DeferredRoute | Record<string, unknown>;

interface FetchPlan {
  readonly inspect?: Array<Record<string, unknown>>;
  /** Identity pages keyed by the requested `after` cursor, optioned a
   * revision-nine (stale) error response. */
  readonly identityPages?: Record<string, Record<string, unknown>>;
  readonly identityRevisionError?: { revision: number; model: Record<string, unknown>; staleCalls: number };
  readonly identityTailStaleFor?: string;
  readonly identityTailStaleCalls?: number;
  readonly agentOutputs?: Array<DeferredEntry>;
  readonly agentOutput?: (path: string, call: number) => Response | Promise<Response>;
}

function signalOf(init: RequestInit): AbortSignal | undefined {
  const signal = init.signal;
  return signal === undefined ? undefined : (signal as AbortSignal);
}

function deferred(): DeferredRoute & { reject: (cause: unknown) => void } {
  let resolve!: (model: unknown) => void;
  let reject!: (cause: unknown) => void;
  const promise = new Promise<Response>((accept, deny) => {
    resolve = (model: unknown) => accept(jsonResponse(model as Record<string, unknown>));
    reject = (cause: unknown) => deny(cause);
  });
  return { promise, settle: resolve, reject };
}

function identityPage(records: unknown[], after: number, nextAfter: number | null, revision = 7) {
  return {
    schema_version: 1,
    kind: "identity",
    run_id: RUN,
    revision,
    after,
    records,
    next_after: nextAfter,
  };
}

/** The page-shaped fixture: the first page carries the first two
 * records, the continuation page the rest. */
const IDENTITY_PAGES: Record<string, Record<string, unknown>> = {
  "0": identityPage(IDENTITY_RECORDS.slice(0, 2), 0, 2),
  "2": identityPage(IDENTITY_RECORDS.slice(2), 2, null),
};
const IDENTITY_COMPLETE: Record<string, Record<string, unknown>> = {
  "0": identityPage(IDENTITY_RECORDS, 0, null),
};
/** A tail plan: the initial page leaves a cursor; the continuation is
 * empty so the streams complete there. */
const IDENTITY_TAIL: Record<string, Record<string, unknown>> = {
  "0": identityPage(IDENTITY_RECORDS, 0, 8),
  "8": identityPage([], 8, null),
};

function agentOutputDocument(overrides: Record<string, unknown> = {}) {
  return {
    schema_version: 1,
    kind: "agent_output",
    run_id: RUN,
    execution_index: 2,
    state_id: "dev_entry",
    output_id: "report",
    digest: OUTPUT_DIGEST,
    byte_count: OUTPUT_BYTES.length,
    offset: 0,
    limit: 65536,
    returned_byte_count: OUTPUT_BYTES.length,
    next_offset: null,
    data_base64: b64(OUTPUT_TEXT),
    ...overrides,
  };
}

/** The deferred routes must honor the transport abort: a superseded
 * desire never keeps the fetch settled. */
async function whenResponse(gate: DeferredRoute, init?: RequestInit): Promise<Response> {
  return await new Promise<Response>((resolve, reject) => {
    const signal = init === undefined ? null : (signalOf(init) ?? null);
    const onAbort = () => reject(new Error("aborted"));
    if (signal !== null) {
      if (signal.aborted) {
        onAbort();
        return;
      }
      signal.addEventListener("abort", onAbort, { once: true });
    }
    gate.promise.then(
      (response) => {
        if (signal !== null) signal.removeEventListener("abort", onAbort);
        resolve(response);
      },
      (cause) => {
        if (signal !== null) signal.removeEventListener("abort", onAbort);
        reject(cause);
      },
    );
  });
}

function makeFetch(plan: FetchPlan = {}) {
  const identityGets: string[] = [];
  const outputGets: string[] = [];
  const posts: string[] = [];
  const inspectSeq = { index: 0 };
  let tailStaleSeq = 0;
  let revisionErrorSeq = 0;
  let outputSeq = 0;
  const fetchImpl = async (path: string, init?: RequestInit): Promise<Response> => {
    const method = init !== undefined && typeof init.method === "string" ? init.method : "GET";
    if (method === "POST") {
      posts.push(path);
      return jsonResponse({ schema_version: 1, kind: "command_result", run_id: RUN, outcome: "succeeded", exit_code: 0 });
    }
    if (path === "/v1/projects") {
      return jsonResponse(projectsDocument());
    }
    if (path === "/v1/runs" || path.startsWith("/v1/runs?")) {
      return jsonResponse(runsPageDocument([RUN]));
    }
    if (/^\/v1\/runs\/[^/]+$/.test(path)) {
      const inspect = plan.inspect ?? [];
      const current = inspect[inspectSeq.index] ?? inspect[inspect.length - 1];
      inspectSeq.index += 1;
      if (current === undefined) {
        return jsonResponse(runDocument(RUN, 7, "succeeded", { kind: "succeeded", terminalStateId: "done" }));
      }
      return jsonResponse(current as never);
    }
    if (/^\/v1\/runs\/[^/]+\/events\?/.test(path)) {
      return jsonResponse({ schema_version: 1, kind: "events", run_id: RUN, revision: 7, events: [], next_after: null });
    }
    if (/^\/v1\/runs\/[^/]+\/logs/.test(path)) {
      return jsonResponse({ schema_version: 1, kind: "worker_logs", run_id: RUN, revision: 7, logs: [] });
    }
    if (/^\/v1\/runs\/[^/]+\/changes/.test(path)) {
      return jsonResponse({ schema_version: 1, kind: "error", layer: "binding", reason: "binding_not_found" });
    }
    if (/^\/v1\/runs\/[^/]+\/execution-bindings\?/.test(path)) {
      return jsonResponse({ schema_version: 1, kind: "execution_bindings", run_id: RUN, revision: 7, after: 0, bindings: [], next_after: null });
    }
    if (/^\/v1\/runs\/([^/]+)\/identity\?/.test(path)) {
      identityGets.push(path);
      if (
        plan.identityRevisionError !== undefined &&
        path.includes(`revision=${plan.identityRevisionError.revision}`) &&
        revisionErrorSeq < plan.identityRevisionError.staleCalls
      ) {
        revisionErrorSeq += 1;
        return jsonResponse(plan.identityRevisionError.model);
      }
      if (
        plan.identityTailStaleFor !== undefined &&
        path.includes(plan.identityTailStaleFor) &&
        tailStaleSeq < (plan.identityTailStaleCalls ?? 1)
      ) {
        tailStaleSeq += 1;
        return jsonResponse({ schema_version: 1, kind: "error", layer: "request", reason: "stale_snapshot" });
      }
      const afterMatch = /[?&]after=(\d+)/.exec(path);
      const pages = plan.identityPages ?? IDENTITY_COMPLETE;
      const afterKey = afterMatch === null ? "0" : (afterMatch[1] as string);
      const current = pages[afterKey] ?? {
        ...identityPage(IDENTITY_RECORDS, 0, null),
        after: Number(afterKey),
        records: IDENTITY_RECORDS.slice(Number(afterKey)),
        next_after: null,
      };
      if (current !== undefined && current !== null && "settle" in current) {
        return await whenResponse((current as unknown as DeferredRoute), init);
      }
      // identity pages serve at the revision the client pinned, so the
      // fixture does not duplicate page maps per revision
      const revisionMatch = /[?&]revision=(\d+)/.exec(path);
      const revision = revisionMatch === null ? current["revision"] : Number(revisionMatch[1]);
      return jsonResponse({ ...current, revision });
    }
    if (/^\/v1\/runs\/[^/]+\/agent-outputs\//.test(path)) {
      outputGets.push(path);
      if (plan.agentOutput !== undefined) {
        const attempt = outputSeq;
        outputSeq += 1;
        const served = await plan.agentOutput(path, attempt);
        return served;
      }
      const entries = plan.agentOutputs ?? [];
      const current = entries[outputSeq] ?? entries[entries.length - 1];
      outputSeq += 1;
      if (current === undefined) {
        return jsonResponse({ schema_version: 1, kind: "error", layer: "request", reason: "invalid_cursor" });
      }
      if (current !== undefined && current !== null && "settle" in current) {
        return await whenResponse((current as unknown as DeferredRoute), init);
      }
      return jsonResponse(current as never);
    }
    throw new Error(`harness fetch not routed: ${path}`);
  };
  return { fetchImpl, identityGets, outputGets, posts };
}

function runDocOutputs(revision: number): Record<string, unknown> {
  return {
    schema_version: 1,
    kind: "run",
    run_id: RUN,
    revision,
    status: "succeeded",
    boundary: { kind: "succeeded", terminalStateId: "done" },
    outputs: [{ id: "report", type: "file", required: true, present: true, digest: OUTPUT_DIGEST }],
  };
}

const harnessOf = async (plan: FetchPlan = {}): Promise<{ harness: UiHarness; probe: ReturnType<typeof makeFetch> }> => {
  const probe = makeFetch(plan);
  const harness = await createUiHarness({ fetchImpl: probe.fetchImpl as never }) as unknown as UiHarness;
  harness.click("refresh-runs");
  await Bun.sleep(2);
  return { harness, probe };
};

const reviewStatus = (harness: UiHarness): string => harness.element("review-status").textContent;

describe("ui review wiring: the real module under the fake DOM", () => {
  test("v1. the applied inspect issues exactly the pinned three identity GETs and renders the partial note", async () => {
    const { harness, probe } = await harnessOf({ identityPages: IDENTITY_PAGES });
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    const initial = `/v1/runs/${RUN}/identity?after=0&revision=7&limit=100`;
    expect(probe.identityGets).toEqual([initial, initial, initial]);
    expect(harness.reviewSectionHidden()).toBe(false);
    // the first page merges immediately; the partial note carries the state
    expect(reviewStatus(harness)).toBe("");
    expect(harness.reviewOutputRows()).toEqual([
      "The pinned review stream is not complete yet; the accepted outputs, the decision records and the Open buttons appear once it is.",
    ]);
    expect(probe.posts).toEqual([]);
  });

  test("v2. the completed stream renders the cards and hides the Load more control", async () => {
    const { harness, probe } = await harnessOf({ identityPages: IDENTITY_PAGES });
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    probe.identityGets.length = 0;
    probe.identityGets.push("", "", "");
    harness.element("review-identity-load-more").click();
    await Bun.sleep(5);
    expect(probe.identityGets[3]).toBe(`/v1/runs/${RUN}/identity?after=2&revision=7&limit=100`);
    expect(harness.reviewMeta()).toContain("complete");
    const outputRows = harness.reviewOutputRows();
    expect(outputRows).toHaveLength(2);
    expect(outputRows[0]).toContain("report");
    expect(outputRows[0]).toContain(OUTPUT_DIGEST);
    const decisionRows = harness.reviewDecisionRows();
    expect(decisionRows).toHaveLength(2);
    expect(decisionRows[0]).toContain("selected");
    expect(decisionRows[0]).toContain("hc-1");
    expect(decisionRows[1]).toContain("inconsistent_facts");
    expect(decisionRows[1]).toContain("fc-1");
    expect(harness.reviewButtonState("review-identity-load-more").hidden).toBe(true);
  });

  test("v3. Open serves the chunk and renders the text with the digest meta", async () => {
    const { harness, probe } = await harnessOf({ identityPages: IDENTITY_COMPLETE, agentOutputs: [agentOutputDocument()] });
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    expect(probe.outputGets).toEqual([]);
    harness.reviewOpenOutputRow(0);
    await Bun.sleep(5);
    expect(probe.outputGets).toEqual([`/v1/runs/${RUN}/agent-outputs/2/report?offset=0&limit=65536`]);
    expect(harness.reviewOutputPanelHidden()).toBe(false);
    expect(harness.reviewOutputTitle()).toBe("output report of execution 2");
    expect(harness.reviewOutputBodyText()).toBe(OUTPUT_TEXT);
    expect(harness.reviewOutputMeta()).toContain(OUTPUT_DIGEST.slice(0, 12));
    expect(harness.reviewOutputStatusText()).toContain("served digest is bound to the durable record");
  });

  test("v4. a foreign-chunk digest is the typed contract refusal with no text", async () => {
    const { harness } = await harnessOf({ identityPages: IDENTITY_COMPLETE, agentOutputs: [agentOutputDocument({ digest: sha("9") })] });
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    harness.reviewOpenOutputRow(0);
    await Bun.sleep(5);
    expect(harness.reviewOutputStatusText()).toContain("Failed (contract: artifact_modified).");
    expect(harness.reviewOutputBodyText()).toBe("");
    expect(harness.reviewButtonState("review-output-retry").hidden).toBe(true);
  });

  test("v5. a directory-kind output is the stable unavailable state without a retry", async () => {
    const { harness } = await harnessOf({
      identityPages: IDENTITY_COMPLETE,
      agentOutput: () =>
        jsonResponse({ schema_version: 1, kind: "error", layer: "request", reason: "unsupported_output_kind" }),
    });
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    harness.reviewOpenOutputRow(0);
    await Bun.sleep(5);
    expect(harness.reviewOutputStatusText()).toContain("This output kind has no served content");
    expect(harness.reviewButtonState("review-output-retry").hidden).toBe(true);
    // the rest of the section stays intact
    expect(harness.reviewOutputRows()).toHaveLength(2);
  });

  test("v6. the transport retry at the same offset preserves the retained bytes and the decoder state", async () => {
    // A real split-multibyte vector: "abcé body" — é is 0xc3 0xa9, and the
    // first chunk ends exactly after the lead byte 0xc3. The continuation
    // therefore carries the trail byte 0xa9 alone; only a preserved
    // decoder state can complete é (a fresh decoder would emit U+FFFD).
    const retryBytes = Buffer.concat([
      Buffer.from("abc", "utf8"),
      Buffer.from([0xc3]),
      Buffer.from([0xa9]),
      Buffer.from(" body", "utf8"),
    ]);
    const retryText = retryBytes.toString("utf8");
    const firstBytes = retryBytes.subarray(0, 4);
    const secondBytes = retryBytes.subarray(4);
    const { harness, probe } = await harnessOf({
      identityPages: IDENTITY_COMPLETE,
      agentOutput: (_path, attempt) => {
        if (attempt === 1) {
          // the transport-level failure: the fetch itself rejects
          throw new Error("network gone");
        }
        return jsonResponse(
          attempt === 0
            ? agentOutputDocument({ byte_count: retryBytes.length, returned_byte_count: firstBytes.length, next_offset: firstBytes.length, data_base64: firstBytes.toString("base64") })
            : agentOutputDocument({ byte_count: retryBytes.length, offset: firstBytes.length, returned_byte_count: secondBytes.length, data_base64: secondBytes.toString("base64") }),
        );
      },
    });
    harness.clickRunInspect(0);
    await Bun.sleep(10);
    harness.reviewOpenOutputRow(0);
    await Bun.sleep(10);
    // the lead byte 0xc3 stays pending in the decoder: "abc" only
    expect(harness.reviewOutputStatusText()).toContain("Streaming content (4 bytes retained");
    expect(harness.reviewOutputBodyText()).toBe("abc");
    expect(harness.reviewOutputBodyText().includes("\uFFFD")).toBe(false);
    // the explicit continuation hits the transport failure
    harness.element("review-output-load-more").click();
    await Bun.sleep(10);
    expect(harness.reviewOutputStatusText()).toContain("Failed (transport: network_error).");
    expect(harness.reviewButtonState("review-output-retry").hidden).toBe(false);
    // the retry re-issues the SAME continuation (offset 4) and the same
    // streaming decoder still holds the pending lead byte 0xc3
    harness.element("review-output-retry").click();
    await Bun.sleep(10);
    expect(harness.reviewOutputBodyText()).toBe(retryText);
    expect(harness.reviewOutputBodyText().includes("\uFFFD")).toBe(false);
    expect(harness.reviewOutputBodyText().split("é").length - 1).toBe(1);
    expect(harness.reviewOutputStatusText()).toContain("served digest is bound");
    // the retry re-issues the exact same continuation (a transport retry
    // is the same target identity at the same offset)
    expect(probe.outputGets).toHaveLength(3);
    expect(probe.outputGets[2]).toBe(`/v1/runs/${RUN}/agent-outputs/2/report?offset=4&limit=65536`);
  });

  test("v7. a stale snapshot clears the review view and leaves the detail outputs table untouched", async () => {
    const { harness, probe } = await harnessOf({
      inspect: [runDocOutputs(7), runDocOutputs(8)],
      identityPages: IDENTITY_TAIL,
      // the review's explicit continuation click hits the stale
      // envelope deterministically: exactly one `after=8` response of
      // revision 8 is the 409 document, every initial page is valid,
      // the continuation of the first applied revision stays valid and
      // the continuation after the reload completes the stream
      identityTailStaleFor: "after=8&revision=8",
      identityTailStaleCalls: 1,
    });
    harness.clickRunInspect(0);
    await Bun.sleep(10);
    expect(harness.outputRows()).toHaveLength(1);
    const outputsBefore = harness.outputRows();
    harness.click("inspect-selected");
    await Bun.sleep(10);
    // the review is complete per page at revision 8; the tail is not
    // drained automatically, the explicit load-more press re-issues
    // the pinned continuation GET and hits the stale envelope
    harness.click("review-identity-load-more");
    await Bun.sleep(10);
    expect(reviewStatus(harness)).toContain("The review data was cleared");
    expect(harness.reviewOutputRows()).toEqual([]);
    expect(harness.reviewDecisionRows()).toEqual([]);
    const staleContinuationGets = probe.identityGets.filter((path) => path.endsWith("after=8&revision=8&limit=100")).length;
    expect(staleContinuationGets).toBe(1);
    // D1 stays owned by the detail render; the outputs table still carries its row
    expect(harness.outputRows()).toEqual(outputsBefore);
    // an explicit reload re-issues the initial GET under the same pin
    harness.element("review-reload").click();
    await Bun.sleep(10);
    // the reload restarts the stream from the pinned initial page
    // the restarts of all three consumers at the applied revision 8
    // plus the review's own explicit reload re-issue the initial GET
    const revisionEightGets = probe.identityGets.filter((path) => path.endsWith("after=0&revision=8&limit=100")).length;
    expect(revisionEightGets).toBe(4);
    expect(reviewStatus(harness)).toBe("");
    // the reload re-issues the incomplete stream; its continuation is
    // served validly this time and completes it
    harness.click("review-identity-load-more");
    await Bun.sleep(10);
    expect(harness.reviewOutputRows()).toHaveLength(2);
    expect(reviewStatus(harness)).toBe("");
    const validContinuationGets = probe.identityGets.filter((path) => path.endsWith("after=8&revision=8&limit=100")).length;
    expect(validContinuationGets).toBe(2);
  });

  test("v8. a superseded Open is invalidated and never applies the late response", async () => {
    const first = deferred();
    const { harness, probe } = await harnessOf({
      identityPages: IDENTITY_COMPLETE,
      agentOutputs: [first, agentOutputDocument({ execution_index: 5, output_id: "plan", digest: sha("7") })],
    });
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    harness.reviewOpenOutputRow(0);
    await Bun.sleep(5);
    // the second Open press invalidates the pending first response
    harness.reviewOpenOutputRow(1);
    await Bun.sleep(5);
    first.settle(agentOutputDocument());
    await Bun.sleep(5);
    expect(harness.reviewOutputTitle()).toBe("output plan of execution 5");
    expect(harness.reviewButtonState("review-output-retry").hidden).toBe(true);
    expect(probe.outputGets[1]).toBe(`/v1/runs/${RUN}/agent-outputs/5/plan?offset=0&limit=65536`);
  });

  test("v9. the explicit chunk continuation rides the Load more control", async () => {
    const { harness, probe } = await harnessOf({
      identityPages: IDENTITY_COMPLETE,
      agentOutput: (_path, attempt) => {
        if (attempt === 0) {
          return jsonResponse(
            agentOutputDocument({
              returned_byte_count: 4,
              next_offset: 4,
              data_base64: OUTPUT_BYTES.subarray(0, 4).toString("base64"),
            }),
          );
        }
        return jsonResponse(
          agentOutputDocument({
            offset: 4,
            returned_byte_count: OUTPUT_BYTES.length - 4,
            data_base64: OUTPUT_BYTES.subarray(4).toString("base64"),
          }),
        );
      },
    });
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    harness.reviewOpenOutputRow(0);
    await Bun.sleep(5);
    expect(harness.reviewOutputStatusText()).toContain("Streaming content (4 bytes retained");
    expect(harness.reviewOutputBodyText()).toBe(OUTPUT_TEXT.slice(0, 4));
    harness.element("review-output-load-more").click();
    await Bun.sleep(5);
    expect(probe.outputGets).toEqual([
      `/v1/runs/${RUN}/agent-outputs/2/report?offset=0&limit=65536`,
      `/v1/runs/${RUN}/agent-outputs/2/report?offset=4&limit=65536`,
    ]);
    expect(harness.reviewOutputStatusText()).toContain("served digest is bound");
    expect(harness.reviewOutputBodyText()).toBe(OUTPUT_TEXT);
  });
});

describe("ui review wiring: the per-owner source pins", () => {
  test("the applied-inspect owner count grows by exactly the S7 review viewer", () => {
    expect(appSource.split("inspectApplied(").length - 1).toBe(10);
  });

  test("no new AbortController owner is added by S7", () => {
    expect(appSource.split("new AbortController(").length - 1).toBe(6);
  });

  test("the D1 run-output digest domain is never referenced by the UI", () => {
    expect(appSource.includes("pipeline-v2-run-output")).toBe(false);
  });

  test("the relocated run-outputs table stays exactly one in the DOM manifest", () => {
    expect(htmlSource.match(/id="outputs-table"/g)).toHaveLength(1);
    expect(htmlSource.match(/id="review-section"/g)).toHaveLength(1);
  });
});