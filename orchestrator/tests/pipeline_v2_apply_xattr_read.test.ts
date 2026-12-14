/**
 * The two-call extended-attribute value read discipline
 * (`readXattrValueTwoCall`): the single owner of the size-query →
 * exact-length-read protocol shared by BOTH adapters (the path probe
 * and the fd gate). The battery drives the discipline through fake
 * query callbacks — a real kernel never short-reads `lgetxattr`, so
 * the discipline is exercised at its injection boundary and both
 * adapters are pinned to delegate to this one owner.
 */
import { describe, expect, test } from "bun:test";
import { readXattrValueTwoCall } from "../src/pipeline_v2_apply_metadata_probe_internal.ts";

describe("metadata probe: two-call value read discipline", () => {
  const workspaceBytes = (): Uint8Array => {
    const hex = "73797374656d5f753a6f626a6563745f723a646f636b65725f68656c7065725f776f726b73706163655f743a733000";
    const out = new Uint8Array(hex.length / 2);
    for (let index = 0; index < out.length; index += 1) {
      out[index] = parseInt(hex.slice(index * 2, index * 2 + 2), 16);
    }
    return out;
  };

  const errnoOf = (code: number): (() => number) => () => code;

  test("an exact two-call read returns the full raw value", () => {
    const value = workspaceBytes();
    let calls = 0;
    const outcome = readXattrValueTwoCall(
      (buffer, size) => {
        calls += 1;
        if (calls === 1) {
          expect(buffer.length).toBe(0);
          expect(size).toBe(0);
          return BigInt(value.length);
        }
        expect(buffer.length).toBe(value.length);
        expect(size).toBe(value.length);
        buffer.set(value, 0);
        return BigInt(value.length);
      },
      errnoOf(0),
      64 * 1024,
    );
    expect(outcome).toEqual({ kind: "present", value });
    expect(calls).toBe(2);
  });

  test("a short second read is refused even when the missing tail byte would read as NUL", () => {
    const value = workspaceBytes();
    let calls = 0;
    const outcome = readXattrValueTwoCall(
      (buffer, size) => {
        calls += 1;
        if (calls === 1) {
          return BigInt(value.length);
        }
        // Drop the last byte (the trailing NUL); the buffer keeps its
        // zero fill at that position — zero-fill acceptance is forbidden.
        buffer.set(value.subarray(0, value.length - 1), 0);
        return BigInt(value.length - 1);
      },
      errnoOf(0),
      64 * 1024,
    );
    expect(outcome).toEqual({ kind: "short_read", announced: value.length, returned: value.length - 1 });
    expect(calls).toBe(2);
  });

  test("an oversized announced value is refused before the second call", () => {
    let calls = 0;
    const outcome = readXattrValueTwoCall(
      () => {
        calls += 1;
        return BigInt(2 * 64 * 1024);
      },
      errnoOf(0),
      64 * 1024,
    );
    expect(outcome).toEqual({ kind: "oversized" });
    expect(calls).toBe(1);
  });

  test("the errno matrix of the size query is classified fail-closed", () => {
    for (const [code, expected] of [
      [61, "absent"],
      [95, "absent"],
      [38, "absent"],
      [2, "unreachable"],
      [34, "unreadable"],
      [13, "unreadable"],
      [1, "unreadable"],
      [5, "unreadable"],
    ] as const) {
      const outcome = readXattrValueTwoCall(() => -1n, errnoOf(code), 64 * 1024);
      expect(outcome).toEqual({ kind: expected });
    }
  });

  test("a second-call failure never becomes an allowed absence", () => {
    for (const [code, expected] of [
      [61, "unreadable"],
      [95, "unreadable"],
      [38, "unreadable"],
      [34, "unreadable"],
      [5, "unreadable"],
      [2, "unreachable"],
    ] as const) {
      let calls = 0;
      const outcome = readXattrValueTwoCall(
        () => {
          calls += 1;
          return calls === 1 ? BigInt(47) : -1n;
        },
        errnoOf(code),
        64 * 1024,
      );
      expect(outcome).toEqual({ kind: expected });
    }
  });

  test("a zero-size announced value is present with an empty value", () => {
    let calls = 0;
    const outcome = readXattrValueTwoCall(
      () => {
        calls += 1;
        return 0n;
      },
      errnoOf(0),
      64 * 1024,
    );
    expect(outcome).toEqual({ kind: "present", value: new Uint8Array(0) });
    expect(calls).toBe(1);
  });

  test("both adapters delegate to the single two-call owner", async () => {
    const probeSource = await Bun.file("src/pipeline_v2_apply_metadata_probe_internal.ts").text();
    const verifySource = await Bun.file("src/pipeline_v2_apply_verify_internal.ts").text();
    expect(probeSource.split("readXattrValueTwoCall(").length - 1).toBe(2);
    expect(verifySource.split("readXattrValueTwoCall(").length - 1).toBe(1);
    expect(verifySource.includes("import { readXattrValueTwoCall }")).toBe(true);
    expect(probeSource.split("binding.lgetxattr(").length - 1).toBe(1);
    expect(verifySource.split("fdOps.fgetxattr(").length - 1).toBe(1);
  });
});
