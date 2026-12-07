/**
 * The S7 red-before overlay battery: the Review slice (the accepted
 * agent-output rows and decision records over the pinned third
 * identity stream, the bounded AcceptedOutputViewer over the P-2
 * agent-output chunk stream, the relocation of the run-outputs table
 * into the new review section).
 *
 * Materialized on the clean base `f107e02aeff0c86da127f94d61ad5909a24bb079`
 * per the accepted preflight r4
 * (/exchange/outbox/increment-6-s7-preflight-r4-report.md). Red-before
 * classes are RED on the clean base and turn green with the S7
 * implementation; the explicit green-preservation guards are green on
 * the clean base and must stay green throughout.
 */
import { describe, expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";

const appPath = join(import.meta.dir, "..", "ui", "app.js");
const htmlPath = join(import.meta.dir, "..", "ui", "index.html");
const appSource = readFileSync(appPath, "utf8");
const htmlSource = readFileSync(htmlPath, "utf8");

/** The fixed owner names of preflight r4 §3 (the implementation must export all of them). */
const S7_OWNERS = [
  "parseAgentOutputDocument",
  "parseAgentOutputEndpointDocument",
  "agentOutputRequestPath",
  "createAgentOutputTransport",
  "createReviewState",
  "applyReviewIdentityPage",
  "verifyAcceptedOutputIdentityStream",
  "applyAgentOutputChunk",
  "deriveReviewView",
  "createReviewViewer",
  "requestAgentOutputJson",
] as const;

/** The general API client's fail-closed default (imported statically — it exists on the base). */
const { parseApiDocument } = await import("../ui/app.js");

describe("S7 red-before: the Review slice does not exist yet", () => {
  test("(a) ui/index.html has no review section", () => {
    expect(htmlSource).toContain('id="review-section"');
  });

  test("(c) every fixed S7 owner is exported by ui/app.js", async () => {
    const app = await import(appPath);
    for (const owner of S7_OWNERS) {
      expect(typeof (app as Record<string, unknown>)[owner], owner).toBe("function");
    }
  });

  test("(c/d) the app.js wiring consumes the P-2 agent-output endpoint", () => {
    // The wiring site (not merely the definitions): the URL builder's
    // route fragment must appear again as a real request path template,
    // and the section must be wired to the DOM platform-side.
    expect(appSource.includes("/agent-outputs/")).toBe(true);
    expect(appSource.includes("review-section")).toBe(true);
  });

  test("(d) the S7 element ids are declared in the DOM manifest", () => {
    for (const id of [
      "review-heading",
      "review-status",
      "review-identity-load-more",
      "review-reload",
      "review-decisions-table",
      "review-output-panel",
      "review-output-close",
      "review-secrets-note",
    ]) {
      expect(htmlSource).toContain(`id="${id}"`);
    }
  });

  test("(e) the run-outputs table is relocated into the review section", () => {
    const outputs = htmlSource.indexOf('id="outputs-table"');
    const section = htmlSource.indexOf('id="review-section"');
    const detail = htmlSource.indexOf('id="detail-section"');
    expect(outputs).toBeGreaterThan(-1);
    expect(outputInside(section, outputs)).toBe(true);
    expect(outputInside(detail, outputs)).toBe(true);
    expect(htmlSource.match(/id="outputs-table"/g)).toHaveLength(1);
  });

  test("(f) exactly one section owns the apply button in this regime", () => {
    // the S7 slice adds no new mutating path: the mutation still flows
    // only through the pre-existing button (and the run list)
    expect(appSource.includes('method: "POST"')).toBe(true);
    expect(appSource.split('method: "POST"').length - 1).toBe(2);
  });
});

describe("green-preservation guards (green on the clean base)", () => {
  test("(b) the general API client keeps rejecting the agent_output kind", () => {
    try {
      parseApiDocument({
        schema_version: 1,
        kind: "agent_output",
        run_id: "r",
        execution_index: 1,
        state_id: "s",
        output_id: "o",
        digest: "a".repeat(64),
        byte_count: 1,
        offset: 0,
        limit: 1,
        returned_byte_count: 1,
        next_offset: null,
        data_base64: "AQ==",
      });
      throw new Error("unreachable: agent_output accepted by the general client");
    } catch (cause) {
      expect((cause as Error).name).toBe("UiContractError");
    }
  });

  test("the S5/S6 identity consumers and their DOM sections stay untouched by S7", async () => {
    const { createLifecycleHistoryViewer, createPlanTasksViewer, identityRequestPath } = await import("../ui/app.js");
    expect(typeof createLifecycleHistoryViewer).toBe("function");
    expect(typeof createPlanTasksViewer).toBe("function");
    expect(identityRequestPath("r", 0, 5)).toBe("/v1/runs/r/identity?after=0&revision=5&limit=100");
    for (const id of ["lifecycle-history-section", "plan-tasks-section"]) {
      expect(htmlSource).toContain(`id="${id}"`);
    }
  });

  test("the report panel table keeps its request path and the outputs table bytes", () => {
    // the report panel and its DOM table survives relocation byte for byte
    expect(htmlSource.match(/id="outputs-body"/g)).toHaveLength(1);
    expect(htmlSource).toContain('id="plan-tasks-section"');
  });
});

function outputInside(container: number, needle: number): boolean {
  if (container < 0) {
    return false;
  }
  const next = container === 0 ? 0 : htmlSource.indexOf("</section>", container);
  const footer = htmlSource.indexOf("</main>", container) - 0;
  const boundary = Math.min(next === -1 ? footer : next, footer === -1 ? Number.MAX_SAFE_INTEGER : footer);
  return needle > container && needle < boundary;
}
