/**
 * Permanent contract suite of the browser UI Review slice (S7): the
 * accepted-output content parser (schema 1, kind `agent_output`), the
 * endpoint classifier, the URL builder, the single-flight content
 * transport pass-through, the third pinned identity consumer and its
 * fail-closed coherence pass, the chunk merge with the streaming
 * decoder, the frozen derivation and the body-cap constants. The wire
 * shape mirrors the shipped endpoint `GET
 * /v1/runs/:runId/agent-outputs/:executionIndex/:outputId`.
 */
import { describe, expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import {
  S7_AGENT_OUTPUT_CHUNK_LIMIT_DEFAULT,
  S7_BODY_RETAINED_BYTES_CAP,
  agentOutputRequestPath,
  applyAgentOutputChunk,
  applyReviewIdentityPage,
  createAgentOutputTransport,
  createReviewState,
  createReviewViewer,
  deriveReviewView,
  parseAgentOutputDocument,
  parseAgentOutputEndpointDocument,
  requestAgentOutputJson,
  verifyAcceptedOutputIdentityStream,
  UiContractError,
} from "../ui/app.js";
import type { UiReviewSectionState } from "../ui/app.js";

const appSource = readFileSync(join(import.meta.dir, "..", "ui", "app.js"), "utf8");

const RUN = "run-review-model";
const sha = (char: string) => char.repeat(64);
const b64 = (text: string) => Buffer.from(text, "utf8").toString("base64");

const EXPECTED = { runId: RUN, executionIndex: 2, outputId: "report" };

function agentOutputDocument(overrides: Record<string, unknown> = {}): Record<string, unknown> {
  return {
    schema_version: 1,
    kind: "agent_output",
    run_id: RUN,
    execution_index: 2,
    state_id: "dev_entry",
    output_id: "report",
    digest: sha("e"),
    byte_count: 5,
    offset: 0,
    limit: 65536,
    returned_byte_count: 5,
    next_offset: null,
    data_base64: b64("hello"),
    ...overrides,
  };
}

/**
 * The S7 identity fixture in the parsed (camelCase) record shapes the
 * shipped `parseIdentityDocument` produces: one accepted agent output
 * per of two agent executions, one selected, one uncovered, one
 * inconsistent and one invalid decision — with only the children the
 * four variants may carry.
 */
const REVIEW_RECORDS = [
  { record: "execution_agent", index: 2, type: "agent", stateId: "dev_entry", executionRole: "stage", iterationIndex: 1, phase: "cleanup_completed", stageTask: null },
  { record: "agent_output", executionIndex: 2, id: "report", digest: sha("e") },
  { record: "execution_agent", index: 5, type: "agent", stateId: "dev_entry", executionRole: "stage", iterationIndex: 2, phase: "outputs_accepted", stageTask: { taskId: "task-a", taskRevision: 2, taskManifestSha256: sha("a"), bodySha256: sha("f") } },
  { record: "agent_output", executionIndex: 5, id: "report", digest: sha("7") },
  { record: "execution_decision", index: 3, type: "decision", stateId: "gate", executionRole: "control", iterationIndex: null, phase: "evaluated", inputDigest: sha("4"), result: { status: "selected", outcome: "continue", decision: "gate", ruleId: "r-continue" } },
  { record: "decision_active_constraint", executionIndex: 3, position: 0, id: "hc-1" },
  { record: "execution_decision", index: 6, type: "decision", stateId: "gate", executionRole: "control", iterationIndex: null, phase: "evaluated", inputDigest: sha("8"), result: { status: "uncovered", outcome: "uncovered" } },
  { record: "decision_active_constraint", executionIndex: 6, position: 0, id: "hc-2" },
  { record: "decision_active_constraint", executionIndex: 6, position: 1, id: "hc-3" },
  { record: "execution_decision", index: 7, type: "decision", stateId: "gate", executionRole: "control", iterationIndex: null, phase: "evaluated", inputDigest: sha("9"), result: { status: "inconsistent_facts", outcome: "inconsistent_facts" } },
  { record: "decision_violated_relation", executionIndex: 7, position: 1, id: "fc-2" },
  { record: "decision_violated_relation", executionIndex: 7, position: 0, id: "fc-1" },
  { record: "execution_decision", index: 8, type: "decision", stateId: "gate", executionRole: "control", iterationIndex: null, phase: "failed", inputDigest: sha("a"), result: { status: "invalid_facts", outcome: "invalid_facts", reason: "non_boolean_fact", factId: "gate-passed", actualType: "string" } },
];

/** The parsed identity page model the client receives. */
const reviewPage = { kind: "identity", runId: RUN, revision: 24, after: 0, records: REVIEW_RECORDS, nextAfter: null };

const contractReason = (run: () => unknown): string => {
  try {
    run();
  } catch (error) {
    return (error as UiContractError).reason;
  }
  return "no-error";
};

const clone = (value: unknown): Record<string, unknown> => JSON.parse(JSON.stringify(value)) as Record<string, unknown>;
const cloneRows = (value: unknown): Record<string, unknown>[] => JSON.parse(JSON.stringify(value)) as Record<string, unknown>[];

type AgentOutputJsonResult = {
  ok: boolean;
  model?: Record<string, unknown>;
  failure?: { layer: string; reason: string };
};

interface ReviewChildRow {
  readonly position?: number;
  readonly id: string;
}

interface ReviewDecisionRow {
  readonly activeConstraints: readonly ReviewChildRow[];
  readonly violatedRelations: readonly ReviewChildRow[];
  readonly result: { readonly status: string } | null;
}

const rec = (index: number): Record<string, unknown> => REVIEW_RECORDS[index]!;

const withStatus = (row: ReviewDecisionRow, status: string): boolean => row.result !== null && row.result.status === status;

const typedDecisions = (result: ReturnType<typeof verifyAcceptedOutputIdentityStream>): readonly ReviewDecisionRow[] =>
  result.decisions as unknown as readonly ReviewDecisionRow[];

const withMergedState = (state: UiReviewSectionState | null): UiReviewSectionState => {
  if (state === null) throw new Error("merged review state expected");
  return state;
};

const withMergedTarget = (state: UiReviewSectionState | null): UiReviewSectionState & { target: Record<string, unknown> } => {
  const merged = withMergedState(state);
  if (merged.target === null) throw new Error("merged review target expected");
  return merged as UiReviewSectionState & { target: Record<string, unknown> };
};

describe("ui review model: the agent-output document parser", () => {
  test("the full document parses with the exact served shape and frozen result", () => {
    const model = parseAgentOutputDocument(agentOutputDocument(), EXPECTED);
    expect(model.kind).toBe("agent_output");
    expect(model.runId).toBe(RUN);
    expect(model.executionIndex).toBe(2);
    expect(model.stateId).toBe("dev_entry");
    expect(model.outputId).toBe("report");
    expect(model.digest).toBe(sha("e"));
    expect(model.byteCount).toBe(5);
    expect(model.offset).toBe(0);
    expect(model.limit).toBe(65536);
    expect(model.returnedByteCount).toBe(5);
    expect(model.nextOffset).toBeNull();
    expect(Buffer.from(model.data as Uint8Array).toString("utf8")).toBe("hello");
    expect(Object.isFrozen(model)).toBe(true);
  });

  test("the request binding rejects foreign runs, executions and outputs before any value check", () => {
    expect(contractReason(() => parseAgentOutputDocument(agentOutputDocument(), { runId: "other", executionIndex: 2, outputId: "report" }))).toBe("unexpected_run");
    expect(contractReason(() => parseAgentOutputDocument(agentOutputDocument(), { runId: RUN, executionIndex: 3, outputId: "report" }))).toBe("unexpected_selection");
    expect(contractReason(() => parseAgentOutputDocument(agentOutputDocument(), { runId: RUN, executionIndex: 2, outputId: "plan" }))).toBe("unexpected_selection");
    expect(contractReason(() => parseAgentOutputDocument(agentOutputDocument(), 5 as unknown as Record<string, unknown>))).toBe("invalid_shape");
  });

  test("unknown versions, kinds, shapes and extra fields fail closed", () => {
    expect(contractReason(() => parseAgentOutputDocument(agentOutputDocument({ schema_version: 2 }), EXPECTED))).toBe("unknown_schema_version");
    expect(contractReason(() => parseAgentOutputDocument(agentOutputDocument({ kind: "events" }), EXPECTED))).toBe("unknown_kind");
    const extra = agentOutputDocument();
    extra["hostile"] = 1;
    expect(contractReason(() => parseAgentOutputDocument(extra, EXPECTED))).toBe("invalid_shape");
    const missing = agentOutputDocument();
    delete (missing as Record<string, unknown>).digest;
    expect(contractReason(() => parseAgentOutputDocument(missing, EXPECTED))).toBe("invalid_shape");
    expect(contractReason(() => parseAgentOutputDocument([agentOutputDocument()] as unknown as Record<string, unknown>, EXPECTED))).toBe("not_a_document");
  });

  test("base64, digest and safe-integer perimeters fail closed", () => {
    expect(contractReason(() => parseAgentOutputDocument(agentOutputDocument({ digest: "zz" }), EXPECTED))).toBe("invalid_shape");
    expect(contractReason(() => parseAgentOutputDocument(agentOutputDocument({ data_base64: "!!!a" }), EXPECTED))).toBe("invalid_shape");
    expect(contractReason(() => parseAgentOutputDocument(agentOutputDocument({ returned_byte_count: 6 }), EXPECTED))).toBe("invalid_shape");
    expect(contractReason(() => parseAgentOutputDocument(agentOutputDocument({ returned_byte_count: 0 }), EXPECTED))).toBe("invalid_shape");
    expect(contractReason(() => parseAgentOutputDocument(agentOutputDocument({ byte_count: 1.5 }), EXPECTED))).toBe("invalid_shape");
    expect(contractReason(() => parseAgentOutputDocument(agentOutputDocument({ offset: -1 }), EXPECTED))).toBe("invalid_shape");
  });

  test("the dense cursor contract fails closed on every violation", () => {
    expect(contractReason(() => parseAgentOutputDocument(agentOutputDocument({ next_offset: 5 }), EXPECTED))).toBe("invalid_shape");
    expect(contractReason(() => parseAgentOutputDocument(agentOutputDocument({ offset: 1, returned_byte_count: 4 }), EXPECTED))).toBe("invalid_shape");
    expect(contractReason(() => parseAgentOutputDocument(agentOutputDocument({ byte_count: 4 }), EXPECTED))).toBe("invalid_shape");
    // a tail must carry the next offset exactly
    expect(contractReason(() => parseAgentOutputDocument(agentOutputDocument({ next_offset: null, byte_count: 8 }), EXPECTED))).toBe("invalid_shape");
    expect(contractReason(() => parseAgentOutputDocument(agentOutputDocument({ next_offset: 4, byte_count: 8 }), EXPECTED))).toBe("invalid_shape");
    expect(contractReason(() => parseAgentOutputDocument(agentOutputDocument({ limit: 65536, returned_byte_count: 65537, data_base64: b64("x".repeat(65537)) }), EXPECTED))).toBe("invalid_shape");
    // an empty chunk is only valid at the exact end
    expect(contractReason(() => parseAgentOutputDocument(agentOutputDocument({ data_base64: "", returned_byte_count: 0, byte_count: 5 }), EXPECTED))).toBe("invalid_shape");
    expect(contractReason(() => parseAgentOutputDocument(agentOutputDocument({ data_base64: "", returned_byte_count: 0, byte_count: 5, next_offset: 5 }), EXPECTED))).toBe("invalid_shape");
  });
});

describe("ui review model: the endpoint classifier and the body client", () => {
  test("one chunk of the requested record, or the endpoint's documented failure envelopes", () => {
    const parsed = parseAgentOutputEndpointDocument(agentOutputDocument(), EXPECTED);
    expect(parsed.kind).toBe("agent_output");
    const errorDocument = { schema_version: 1, kind: "error", layer: "request", reason: "unsupported_output_kind" };
    expect(parseAgentOutputEndpointDocument(errorDocument, EXPECTED)).toEqual({ kind: "error", layer: "request", reason: "unsupported_output_kind" });
    expect(parseAgentOutputEndpointDocument({ schema_version: 1, kind: "command_result", run_id: RUN, outcome: "failed", exit_code: 1, reason: "artifact_modified" }, EXPECTED)).toEqual({
      kind: "command_result",
      runId: RUN,
      outcome: "failed",
      exitCode: 1,
      reason: "artifact_modified",
    });
    expect(contractReason(() => parseAgentOutputEndpointDocument({ schema_version: 1, kind: "command_result", run_id: RUN, outcome: "succeeded", exit_code: 0 }, EXPECTED))).toBe("unexpected_kind");
    expect(contractReason(() => parseAgentOutputEndpointDocument({ schema_version: 1, kind: "events", run_id: RUN, revision: 1, events: [], next_after: null }, EXPECTED))).toBe("unknown_kind");
    expect(contractReason(() => parseAgentOutputEndpointDocument(agentOutputDocument(), { runId: RUN, executionIndex: 2, outputId: "plan" }))).toBe("unexpected_selection");
  });

  test("the body client reuses the request-json flow over a real fetch", async () => {
    const responses: Array<Response> = [];
    const fetcher = async () => responses.length === 0 ? undefined : responses.pop() as Response;
    responses.push(new Response("gone", { status: 503 }));
    const lost = (await requestAgentOutputJson(fetcher, "/x", {}, EXPECTED)) as AgentOutputJsonResult;
    expect(lost.ok).toBe(false);
    expect(lost.failure).toEqual({ layer: "transport", reason: "unexpected_content_type" });
    responses.push(jsonResponseSafe(agentOutputDocument()));
    const ok = (await requestAgentOutputJson(fetcher, "/x", {}, EXPECTED)) as AgentOutputJsonResult;
    expect(ok.ok).toBe(true);
    expect(ok.model!.kind).toBe("agent_output");
    responses.push(jsonResponseSafe(errorDocument()));
    const failed = (await requestAgentOutputJson(fetcher, "/x", {}, EXPECTED)) as AgentOutputJsonResult;
    expect(failed.ok).toBe(true);
    expect(failed.model!.kind).toBe("error");
  });

  function jsonResponseSafe(model: Record<string, unknown>): Response {
    return new Response(JSON.stringify(model) + "\n", { status: 200, headers: { "content-type": "application/json" } });
  }

  function errorDocument(): Record<string, unknown> {
    return { schema_version: 1, kind: "error", layer: "binding", reason: "binding_not_found" };
  }
});

describe("ui review model: the URL builder and the transport pass-through", () => {
  test("one URL shape with offset and limit", () => {
    expect(agentOutputRequestPath(RUN, 2, "report", 0, 65536)).toBe(`/v1/runs/${RUN}/agent-outputs/2/report?offset=0&limit=65536`);
    expect(agentOutputRequestPath(RUN, 2, "report", 5, 100)).toBe(`/v1/runs/${RUN}/agent-outputs/2/report?offset=5&limit=100`);
  });

  test("invalid scalars, cursors and limits fail closed", () => {
    expect(contractReason(() => agentOutputRequestPath("bad id", 2, "report", 0, 100))).toBe("invalid_request");
    expect(contractReason(() => agentOutputRequestPath(RUN, 0, "report", 0, 100))).toBe("invalid_request");
    expect(contractReason(() => agentOutputRequestPath(RUN, 2, "bad/id", 0, 100))).toBe("invalid_request");
    expect(contractReason(() => agentOutputRequestPath(RUN, 2, "report", -1, 100))).toBe("invalid_cursor");
    expect(contractReason(() => agentOutputRequestPath(RUN, 2, "report", 0, 0))).toBe("invalid_cursor");
    expect(contractReason(() => agentOutputRequestPath(RUN, 2, "report", 0, S7_BODY_RETAINED_BYTES_CAP + 1))).toBe("invalid_cursor");
    // the S7 request bound is the chunk limit (min(65536, remaining)),
    // not the retained cap: 65536 stays valid, 65537 is fail-closed
    expect(agentOutputRequestPath(RUN, 2, "report", 0, S7_AGENT_OUTPUT_CHUNK_LIMIT_DEFAULT)).toBe(`/v1/runs/${RUN}/agent-outputs/2/report?offset=0&limit=65536`);
    expect(contractReason(() => agentOutputRequestPath(RUN, 2, "report", 0, S7_AGENT_OUTPUT_CHUNK_LIMIT_DEFAULT + 1))).toBe("invalid_cursor");
  });

  test("the transport is a pass-through of the shared stream factory", sourcePin);
});

describe("ui review model: the third pinned identity consumer", () => {
  test("createReviewState and the page merge carry the same pinned continuation rules", () => {
    const state = createReviewState(RUN, 24);
    expect(contractReason(() => createReviewState("bad id", 1))).toBe("invalid_run_id");
    expect(contractReason(() => createReviewState(RUN, 0))).toBe("invalid_shape");
    const merged = withMergedState(applyReviewIdentityPage(state, reviewPage, 0));
    expect(merged.identity.records.length).toBe(REVIEW_RECORDS.length);
    expect(merged.identity.nextAfter).toBeNull();
    expect(merged.identity.loaded).toBe(true);
    expect(state.identity.records.length).toBe(0);
  });

  test("the pinned merge rejects a revision or cursor drift and a foreign page", () => {
    const state = createReviewState(RUN, 24);
    expect(contractReason(() => applyReviewIdentityPage(state, clone({ ...reviewPage, revision: 25 }), 0))).toBe("stale_page");
    expect(contractReason(() => applyReviewIdentityPage(state, clone(reviewPage), 3))).toBe("stale_page");
    expect(contractReason(() => applyReviewIdentityPage(state, clone({ ...reviewPage, kind: "events" }), 0))).toBe("invalid_state");
    // the page must carry exactly the requested after: a foreign
    // page.after is a stale page for both a terminal (nextAfter null)
    // and a non-terminal continuation shape
    expect(contractReason(() => applyReviewIdentityPage(state, clone({ ...reviewPage, after: 5 }), 0))).toBe("stale_page");
    expect(contractReason(() => applyReviewIdentityPage(state, clone({ ...reviewPage, records: REVIEW_RECORDS.slice(0, 4), nextAfter: 3, after: 2 }), 0))).toBe("stale_page");
  });

  test("a completing page runs the coherent pass; an incoherent stream is a typed failure", () => {
    const incoherent = clone(reviewPage);
    (incoherent["records"] as unknown[]).unshift({ record: "agent_output", execution_index: 99, id: "x", digest: sha("1") });
    expect(contractReason(() => applyReviewIdentityPage(createReviewState(RUN, 24), incoherent, 0))).toBe("incoherent_stream");
    expect(contractReason(() => applyReviewIdentityPage(createReviewState(RUN, 24), clone({ ...reviewPage, records: REVIEW_RECORDS.slice(0, 4), nextAfter: 1 }), 0))).toBe("no-error");
  });
});

describe("ui review model: the fail-closed coherence pass", () => {
  test("the complete stream resolves the bağlı rows with exact joins", () => {
    const rows = verifyAcceptedOutputIdentityStream(REVIEW_RECORDS);
    expect(rows.agentOutputs).toHaveLength(2);
    expect(rows.agentOutputs[0]!).toEqual({ executionIndex: 2, id: "report", digest: sha("e"), stateId: "dev_entry", executionRole: "stage", phase: "cleanup_completed" });
    expect(rows.agentOutputs[1]!.phase).toBe("outputs_accepted");
    expect(rows.decisions).toHaveLength(4);
    const decisions = typedDecisions(rows);
    const selected = decisions.find((entry) => withStatus(entry, "selected"))!;
    expect(selected.activeConstraints).toEqual([{ position: 0, id: "hc-1" }]);
    expect(selected.violatedRelations).toEqual([]);
    const uncovered = decisions.find((entry) => withStatus(entry, "uncovered"))!;
    expect(uncovered.activeConstraints.map((child) => child.id)).toEqual(["hc-2", "hc-3"]);
    const inconsistent = decisions.find((entry) => withStatus(entry, "inconsistent_facts"))!;
    expect(inconsistent.violatedRelations.map((child) => child.id)).toEqual(["fc-1", "fc-2"]);
    expect(inconsistent.activeConstraints).toEqual([]);
    const invalid = decisions.find((entry) => withStatus(entry, "invalid_facts"))!;
    expect(invalid.activeConstraints).toEqual([]);
    expect(invalid.violatedRelations).toEqual([]);
  });

  test("the cross-kind execution-index uniqueness fails closed on every violation", () => {
    expect(contractReason(() => verifyAcceptedOutputIdentityStream([rec(0), rec(0)]))).toBe("incoherent_stream");
    expect(contractReason(() => verifyAcceptedOutputIdentityStream([rec(0), rec(4), { ...rec(4), index: 2 }]))).toBe("incoherent_stream");
    expect(contractReason(() => verifyAcceptedOutputIdentityStream([{ ...rec(0), record: "execution_decision", type: "decision" }, rec(9), rec(0)]))).toBe("incoherent_stream");
    expect(contractReason(() => verifyAcceptedOutputIdentityStream([{ ...rec(0), index: 3 }, rec(4)]))).toBe("incoherent_stream");
  });

  test("orphan or duplicated accepted outputs fail closed", () => {
    expect(contractReason(() => verifyAcceptedOutputIdentityStream([rec(1)]))).toBe("incoherent_stream");
    expect(contractReason(() => verifyAcceptedOutputIdentityStream([rec(0), rec(1), rec(1)]))).toBe("incoherent_stream");
  });

  test("orphaned decision children and positional gaps fail closed", () => {
    const orphan = cloneRows(REVIEW_RECORDS);
    orphan.push({ record: "decision_active_constraint", execution_index: 99, position: 0, id: "x" });
    expect(contractReason(() => verifyAcceptedOutputIdentityStream(orphan))).toBe("incoherent_stream");
    const gap = cloneRows(REVIEW_RECORDS);
    (gap[5] as Record<string, unknown>).position = 1;
    expect(contractReason(() => verifyAcceptedOutputIdentityStream(gap))).toBe("incoherent_stream");
    const dup = cloneRows(REVIEW_RECORDS);
    dup.push({ ...rec(5) });
    expect(contractReason(() => verifyAcceptedOutputIdentityStream(dup))).toBe("incoherent_stream");
  });

  test("children attach only to the decision variants that can carry them", () => {
    const violatedOnSelected = cloneRows(REVIEW_RECORDS);
    violatedOnSelected.push({ record: "decision_violated_relation", execution_index: 3, position: 0, id: "fc-1" });
    expect(contractReason(() => verifyAcceptedOutputIdentityStream(violatedOnSelected))).toBe("incoherent_stream");
    const violatedOnUncovered = cloneRows(REVIEW_RECORDS);
    violatedOnUncovered.push({ record: "decision_violated_relation", execution_index: 6, position: 0, id: "fc-1" });
    expect(contractReason(() => verifyAcceptedOutputIdentityStream(violatedOnUncovered))).toBe("incoherent_stream");
    const activeOnInconsistent = cloneRows(REVIEW_RECORDS);
    activeOnInconsistent.push({ record: "decision_active_constraint", execution_index: 7, position: 0, id: "hc-1" });
    expect(contractReason(() => verifyAcceptedOutputIdentityStream(activeOnInconsistent))).toBe("incoherent_stream");
    const childOnInvalid = cloneRows(REVIEW_RECORDS);
    childOnInvalid.push({ record: "decision_active_constraint", execution_index: 8, position: 0, id: "hc-1" });
    expect(contractReason(() => verifyAcceptedOutputIdentityStream(childOnInvalid))).toBe("incoherent_stream");
    const childOnNull = cloneRows(REVIEW_RECORDS);
    childOnNull.push(
      { ...rec(4), index: 9, result: null },
      { record: "decision_active_constraint", execution_index: 9, position: 0, id: "hc-1" },
    );
    expect(contractReason(() => verifyAcceptedOutputIdentityStream(childOnNull))).toBe("incoherent_stream");
  });
});

/** One in-flight target of the unit battery, built at the documented
 * shape the viewer creates. */
function targetWith(overrides: Record<string, unknown> = {}): Record<string, unknown> {
  return {
    key: "output:2:report",
    executionIndex: 2,
    outputId: "report",
    stateId: "dev_entry",
    expectedDigest: sha("e"),
    epoch: 1,
    readerId: 1,
    status: "requesting",
    envelope: null,
    cursor: 0,
    inFlightLimit: 65536,
    truncatedPending: false,
    chunkCount: 0,
    retained: Object.freeze([]),
    retainedBytes: 0,
    decodedText: "",
    decoder: null,
    terminal: false,
    truncated: false,
    unavailable: false,
    failure: null,
    ...overrides,
  };
}

function stateWithTarget(target: Record<string, unknown>): ReturnType<typeof createReviewState> {
  const base = applyReviewIdentityPage(createReviewState(RUN, 24), reviewPage, 0);
  const next = JSON.parse(JSON.stringify(base)) as Record<string, unknown>;
  next["target"] = JSON.parse(JSON.stringify(target));
  return next as unknown as ReturnType<typeof createReviewState>;
}

describe("ui review model: the chunk merge with the streaming decoder", () => {
  test("one terminal chunk binds the envelope and publishes nothing until ready", () => {
    const state = stateWithTarget(targetWith());
    const merged = withMergedTarget(applyAgentOutputChunk(state, parseAgentOutputDocument(agentOutputDocument(), EXPECTED), 0, 65536, 1));
    expect(merged.target.status).toBe("ready");
    expect(merged.target.envelope).toEqual({ digest: sha("e"), stateId: "dev_entry", byteCount: 5 });
    expect(merged.target.decodedText).toBe("hello");
    expect(merged.target.readerId).toBe(2);
    expect(merged.target.terminal).toBe(true);
  });

  test("a first-chunk binding mismatch is the typed artifact_modified failure", () => {
    const state = stateWithTarget(targetWith({ expectedDigest: sha("x") }));
    expect(contractReason(() => applyAgentOutputChunk(state, parseAgentOutputDocument(agentOutputDocument(), EXPECTED), 0, 65536, 1))).toBe("artifact_modified");
    const wrongState = stateWithTarget(targetWith({ stateId: "other_state" }));
    expect(contractReason(() => applyAgentOutputChunk(wrongState, parseAgentOutputDocument(agentOutputDocument(), EXPECTED), 0, 65536, 1))).toBe("artifact_modified");
  });

  test("the request binding is the triple cursor equality and the later envelope is immutable", () => {
    const state = stateWithTarget(targetWith());
    const doc = agentOutputDocument();
    expect(contractReason(() => applyAgentOutputChunk(state, parseAgentOutputDocument(doc, EXPECTED), 5, 65536, 1))).toBe("stale_request");
    expect(contractReason(() => applyAgentOutputChunk(state, parseAgentOutputDocument(doc, EXPECTED), 0, 65536, 2))).toBe("stale_reader");
    expect(contractReason(() => applyAgentOutputChunk(state, parseAgentOutputDocument(doc, EXPECTED), 0, 100, 1))).toBe("request_mismatch");
    const started = applyAgentOutputChunk(state, parseAgentOutputDocument(doc, EXPECTED), 0, 65536, 1);
    const drifted = agentOutputDocument({ digest: sha("9") });
    expect(contractReason(() => applyAgentOutputChunk(state, parseAgentOutputDocument(drifted, EXPECTED), 0, 65536, 1))).toBe("artifact_modified");
    const fresh = stateWithTarget(targetWith({ status: "streaming", envelope: { digest: sha("e"), stateId: "dev_entry", byteCount: 5 }, readerId: 7 }));
    expect(contractReason(() => applyAgentOutputChunk(fresh, parseAgentOutputDocument(agentOutputDocument({ digest: sha("9") }), EXPECTED), 0, 65536, 7))).toBe("envelope_drift");
  });

  test("the body is decoded across chunks through the surviving streaming decoder", () => {
    const chunkOne = Buffer.from([0x61, 0xc3]);
    const chunkTwo = Buffer.from([0xa9]);
    const first = {
      schema_version: 1,
      kind: "agent_output",
      run_id: RUN,
      execution_index: 2,
      state_id: "dev_entry",
      output_id: "report",
      digest: sha("e"),
      byte_count: 3,
      offset: 0,
      limit: 65536,
      returned_byte_count: 2,
      next_offset: 2,
      data_base64: chunkOne.toString("base64"),
    };
    const second = {
      ...agentOutputDocument(),
      byte_count: 3,
      offset: 2,
      returned_byte_count: 1,
      data_base64: chunkTwo.toString("base64"),
    };
    const state = stateWithTarget(targetWith());
    const afterFirst = withMergedTarget(applyAgentOutputChunk(state, parseAgentOutputDocument(first as never, EXPECTED), 0, 65536, 1));
    expect(afterFirst.target.decodedText).toBe("a");
    expect(afterFirst.target.status).toBe("streaming");
    expect(afterFirst.target.decoder).not.toBeNull();
    const afterSecond = withMergedTarget(applyAgentOutputChunk(afterFirst, parseAgentOutputDocument(second, EXPECTED), 2, 65536, 2));
    expect(afterSecond.target.decodedText).toBe("aé");
    expect(afterSecond.target.status).toBe("ready");
    expect(afterSecond.target.remainderVisible === undefined).toBe(true);
  });

  test("the first non-UTF8 terminal chunk is the typed decode failure", () => {
    const state = stateWithTarget(targetWith());
    const doc = agentOutputDocument({ byte_count: 2, returned_byte_count: 2, data_base64: Buffer.from([0xff, 0xfe]).toString("base64") });
    expect(contractReason(() => applyAgentOutputChunk(state, parseAgentOutputDocument(doc, EXPECTED), 0, 65536, 1))).toBe("decode_failed");
  });

  test("the retained cap truncates with the declared tail and refuses further merges", () => {
    const kept = S7_BODY_RETAINED_BYTES_CAP - 16;
    const started = stateWithTarget(targetWith({ retainedBytes: kept, envelope: { digest: sha("e"), stateId: "dev_entry", byteCount: S7_BODY_RETAINED_BYTES_CAP + 10 } }));
    expect(contractReason(() => applyAgentOutputChunk(started, parseAgentOutputDocument(agentOutputDocument({ returned_byte_count: 100 }), EXPECTED), 0, 65536, 1))).toBe("invalid_shape");
    const capped = withMergedTarget(applyAgentOutputChunk(
      stateWithTarget(targetWith({ retainedBytes: kept, cursor: kept, envelope: { digest: sha("e"), stateId: "dev_entry", byteCount: S7_BODY_RETAINED_BYTES_CAP + 10 } })),
      parseAgentOutputDocument(agentOutputDocument({ byte_count: S7_BODY_RETAINED_BYTES_CAP + 10, offset: kept, returned_byte_count: 16, data_base64: b64("x".repeat(16)), next_offset: S7_BODY_RETAINED_BYTES_CAP }), EXPECTED),
      kept,
      65536,
      1,
    ));
    expect(capped.target.status).toBe("truncated");
    expect(capped.target.decoder).toBeNull();
    expect(capped.target.truncated).toBe(true);
    expect(contractReason(() => applyAgentOutputChunk(capped, parseAgentOutputDocument(agentOutputDocument({ byte_count: S7_BODY_RETAINED_BYTES_CAP + 10, offset: S7_BODY_RETAINED_BYTES_CAP, returned_byte_count: 1, data_base64: b64("y"), next_offset: S7_BODY_RETAINED_BYTES_CAP + 1 }), EXPECTED), S7_BODY_RETAINED_BYTES_CAP, 65536, 2))).toBe("retention_cap");
  });
});

describe("ui review model: the frozen derivation and the fail-closed publication policy", () => {
  test("the full derivation exposes the rows and no D1 run-output projection", () => {
    const state = applyReviewIdentityPage(createReviewState(RUN, 24), reviewPage, 0);
    const view = deriveReviewView(state);
    expect(view.complete).toBe(true);
    expect(view.agentOutputs).toHaveLength(2);
    expect(view.decisions).toHaveLength(4);
    expect(view.target).toBeNull();
    expect(Object.isFrozen(view)).toBe(true);
  });

  test("a partial stream exposes nothing and a stale/cleared state derives empty rows", () => {
    const partial = applyReviewIdentityPage(createReviewState(RUN, 24), { ...reviewPage, records: REVIEW_RECORDS.slice(0, 3), nextAfter: 3 }, 0);
    const view = deriveReviewView(partial);
    expect(view.complete).toBe(false);
    expect(view.agentOutputs).toEqual([]);
    expect(view.decisions).toEqual([]);
  });

  test("target publishing: ready text, truncated prefix, failed contract destroys all bytes", () => {
    const ready = deriveReviewView(stateWithTarget(targetWith({ status: "ready", decodedText: "full", envelope: { digest: sha("e"), stateId: "dev_entry", byteCount: 5 } })));
    expect(ready.target?.text).toBe("full");
    const truncated = deriveReviewView(stateWithTarget(targetWith({ status: "truncated", decodedText: "prefix", truncated: true, envelope: { digest: sha("e"), stateId: "dev_entry", byteCount: 99999 } })));
    expect(truncated.target?.text).toBe("prefix");
    const failed = deriveReviewView(stateWithTarget(targetWith({ status: "failed", decodedText: "prefix", failure: { layer: "contract", reason: "envelope_drift" } })));
    expect(failed.target?.text).toBeNull();
    expect(failed.target?.failure).toEqual({ layer: "contract", reason: "envelope_drift" });
  });
});

function sourcePin() {
  expect(appSource.split("export function createAgentOutputTransport(io) {").length - 1).toBe(1);
  // no second transport owner, no further AbortController site
  expect(appSource.split("return createStreamTransport(").length - 1).toBe(5);
  expect(appSource.split("new AbortController(").length - 1).toBe(6);
}

describe("ui review model: the exact three-member viewer IO contract", () => {
  test("createReviewViewer accepts exactly identityTransport, agentOutputTransport and onState", () => {
    const baseIo = () => ({
      identityTransport: { fetchIdentity: async () => null },
      agentOutputTransport: { fetchAgentOutput: async () => null },
      onState: () => {},
    });
    expect(() => createReviewViewer(baseIo() as unknown as Record<string, unknown>)).not.toThrow();
    // a hypothetical D1 accessor as an extra own key is rejected
    const extra = baseIo() as Record<string, unknown>;
    extra["appliedRunModelAccessor"] = () => ({ kind: "run" });
    expect(contractReason(() => createReviewViewer(extra as unknown as Record<string, unknown>))).toBe("invalid_transport_io");
    expect(contractReason(() => createReviewViewer({ identityTransport: {}, onState: () => {} } as unknown as Record<string, unknown>))).toBe("invalid_transport_io");
    expect(contractReason(() => createReviewViewer(5 as unknown as Record<string, unknown>))).toBe("invalid_transport_io");
  });
});

describe("ui review model: constants and the D1 digest prohibition", () => {
  test("the two S7 constants are the shipped bounds", () => {
    expect(S7_AGENT_OUTPUT_CHUNK_LIMIT_DEFAULT).toBe(65536);
    expect(S7_BODY_RETAINED_BYTES_CAP).toBe(262144);
  });

  test("no P-3 run-output digest span is ever referenced in the UI", () => {
    expect(appSource.includes("pipeline-v2-run-output")).toBe(false);
  });

  test("deriveReviewView never exposes a comparison against the D1 digest", () => {
    const state = stateWithTarget(targetWith({ status: "ready", decodedText: "hi", envelope: { digest: sha("e"), stateId: "dev_entry", byteCount: 5 } }));
    const view = deriveReviewView(state);
    expect(Object.keys(view.target as Record<string, unknown>)).toEqual(
      expect.arrayContaining(["digest"]),
    );
    // the digest is opaque; nothing on the view joins a run-output record value
    expect(appSource.includes("agent_output.digest ===")).toBe(false);
  });
});
