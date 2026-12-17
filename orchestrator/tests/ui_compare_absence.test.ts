import { describe, expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";

/**
 * The absence pins of the S5 corrective overlay: the source-level facts
 * that must change for the overlay to go green. They are red today (the
 * production surface is untouched) and flip green exactly when the
 * production comparison owner lands — never through a test-only shim.
 * The planning/control placement forms (r2.1 §4.2) are already pinned
 * behaviorally in `tests/ui_compare_authority.test.ts` (R8).
 */

const appSource = readFileSync(join(import.meta.dir, "..", "ui", "app.js"), "utf8");
const typesSource = readFileSync(join(import.meta.dir, "..", "ui", "app.d.ts"), "utf8");

describe("S5 overlay absence pins (red until the production owner lands)", () => {
  test("the comparison derivation owner is defined and wired in the shipped module", () => {
    expect(appSource).toContain("createCompareSelectionOwner");
    expect(appSource).toContain("deriveIterationComparison");
  });

  test("the owner surface is declared in ui/app.d.ts", () => {
    expect(typesSource).toContain("createCompareSelectionOwner");
    expect(typesSource).toContain("deriveIterationComparison");
  });

  test("the legacy module-global generation-keyed selection is gone", () => {
    expect(appSource.includes("lhCompareSelection = {")).toBe(false);
  });

  test("the compare render path consults the owner instead of the generation key map", () => {
    // the option building must no longer derive bare generation string
    // keys for the compare selects
    expect(appSource.includes("const key = String(card.generation.index);")).toBe(false);
  });
});
