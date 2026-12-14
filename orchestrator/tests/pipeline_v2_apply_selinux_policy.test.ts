/**
 * The single pure policy-owner of the transport-owned SELinux xattr
 * policy (`pipeline_v2_apply_selinux_policy_internal.ts`): the exact
 * measured three-entry allowlist consumed by BOTH Apply metadata gates
 * (the path-based preparation probe and the fd-based writer
 * verification) and by the UAT G-1/G-2 admissibility redefinition.
 *
 * The allowlist is defined by MEASUREMENT (preflight r11 §2): the raw
 * `security.selinux` values the docker-helper projection transport
 * stamps on this enforcing host, each INCLUDING its trailing NUL byte.
 * The predicate is a byte-exact full-value comparison — no
 * normalization, no stripping, no length tolerance.
 */
import { describe, expect, test } from "bun:test";
import {
  TRANSPORT_OWNED_SELINUX_VALUES,
  isTransportOwnedSelinuxValue,
} from "../src/pipeline_v2_apply_selinux_policy_internal.ts";

const bytesOf = (hex: string): Uint8Array => {
  const out = new Uint8Array(hex.length / 2);
  for (let index = 0; index < out.length; index += 1) {
    out[index] = parseInt(hex.slice(index * 2, index * 2 + 2), 16);
  }
  return out;
};

// Measured raw forms (preflight r11 §2), each with its trailing NUL.
const SYSTEM_U_WORKSPACE = bytesOf(
  "73797374656d5f753a6f626a6563745f723a646f636b65725f68656c7065725f776f726b73706163655f743a733000",
);
const UNCONFINED_U_WORKSPACE = bytesOf(
  "756e636f6e66696e65645f753a6f626a6563745f723a646f636b65725f68656c7065725f776f726b73706163655f743a733000",
);
const SYSTEM_U_RO_PROJECTION = bytesOf(
  "73797374656d5f753a6f626a6563745f723a646f636b65725f68656c7065725f726f5f70726f6a656374696f6e5f743a733000",
);

describe("apply SELinux transport policy: the measured allowlist", () => {
  test("the allowlist carries exactly the three measured raw forms", () => {
    expect(TRANSPORT_OWNED_SELINUX_VALUES.length).toBe(3);
    const entries = [...TRANSPORT_OWNED_SELINUX_VALUES];
    expect(entries.some((entry) => Buffer.from(entry).equals(Buffer.from(SYSTEM_U_WORKSPACE)))).toBe(true);
    expect(entries.some((entry) => Buffer.from(entry).equals(Buffer.from(UNCONFINED_U_WORKSPACE)))).toBe(true);
    expect(entries.some((entry) => Buffer.from(entry).equals(Buffer.from(SYSTEM_U_RO_PROJECTION)))).toBe(true);
    for (const entry of entries) {
      expect(entry.length === 47 || entry.length === 51).toBe(true);
      expect(entry[entry.length - 1]).toBe(0);
    }
  });

  test("the predicate accepts exactly the three measured forms", () => {
    expect(isTransportOwnedSelinuxValue(SYSTEM_U_WORKSPACE)).toBe(true);
    expect(isTransportOwnedSelinuxValue(UNCONFINED_U_WORKSPACE)).toBe(true);
    expect(isTransportOwnedSelinuxValue(SYSTEM_U_RO_PROJECTION)).toBe(true);
  });

  test("the predicate rejects the unmeasured fourth combination and foreign shapes", () => {
    // unconfined_u x ro_projection_t: the unmeasured fourth combination.
    const fourth = bytesOf(
      "756e636f6e66696e65645f753a6f626a6563745f723a646f636b65725f68656c7065725f726f5f70726f6a656374696f6e5f743a733000",
    );
    expect(isTransportOwnedSelinuxValue(fourth)).toBe(false);
    // Foreign types and users.
    expect(
      isTransportOwnedSelinuxValue(
        bytesOf("73797374656d5f753a6f626a6563745f723a636f6e7461696e65725f66696c655f743a733000"),
      ),
    ).toBe(false);
    expect(
      isTransportOwnedSelinuxValue(
        bytesOf("73797374656d5f753a6f626a6563745f723a646f636b65725f68656c7065725f72756e74696d655f743a733000"),
      ),
    ).toBe(false);
    expect(
      isTransportOwnedSelinuxValue(
        bytesOf("756e636f6e66696e65645f753a6f626a6563745f723a757365725f686f6d655f743a733000"),
      ),
    ).toBe(false);
    // Category-carrying level.
    expect(
      isTransportOwnedSelinuxValue(
        bytesOf("73797374656d5f753a6f626a6563745f723a646f636b65725f68656c7065725f776f726b73706163655f743a73303a63312c633200"),
      ),
    ).toBe(false);
    // Empty value, missing trailing NUL, doubled trailing NUL.
    expect(isTransportOwnedSelinuxValue(new Uint8Array(0))).toBe(false);
    expect(isTransportOwnedSelinuxValue(SYSTEM_U_WORKSPACE.subarray(0, SYSTEM_U_WORKSPACE.length - 1))).toBe(false);
    expect(isTransportOwnedSelinuxValue(new Uint8Array([...SYSTEM_U_WORKSPACE, 0]))).toBe(false);
    // A one-byte mutation of an allowed form.
    const mutated = new Uint8Array(SYSTEM_U_WORKSPACE);
    const first = mutated[0] ?? 0;
    mutated[0] = first ^ 1;
    expect(isTransportOwnedSelinuxValue(mutated)).toBe(false);
    // Non-UTF-8 bytes.
    expect(isTransportOwnedSelinuxValue(new Uint8Array([0xff, 0xfe, 0x00]))).toBe(false);
  });
});

describe("apply SELinux transport policy: permanent source pins", () => {
  const read = async (path: string): Promise<string> => await Bun.file(path).text();

  test("the measured raw forms live in exactly one policy owner", async () => {
    const owner = await read("src/pipeline_v2_apply_selinux_policy_internal.ts");
    for (const hexForm of [
      "73797374656d5f753a6f626a6563745f723a646f636b65725f68656c7065725f776f726b73706163655f743a733000",
      "756e636f6e66696e65645f753a6f626a6563745f723a646f636b65725f68656c7065725f776f726b73706163655f743a733000",
      "73797374656d5f753a6f626a6563745f723a646f636b65725f68656c7065725f726f5f70726f6a656374696f6e5f743a733000",
    ]) {
      let occurrences = 0;
      for (const file of new Bun.Glob("src/**/*.ts").scanSync(".")) {
        const source = await read(file);
        let index = 0;
        while ((index = source.indexOf(hexForm, index)) !== -1) {
          occurrences += 1;
          index += 1;
        }
      }
      expect(occurrences).toBe(1);
      expect(owner.includes(hexForm)).toBe(true);
    }
  });

  test("every production Apply module stays read-only on the xattr plane", async () => {
    const applyModules = [
      ...new Bun.Glob("src/pipeline_v2_apply_*.ts").scanSync("."),
      ...new Bun.Glob("src/pipeline_v2_project_apply*.ts").scanSync("."),
    ].sort();
    expect(applyModules.length).toBeGreaterThanOrEqual(13);
    for (const file of applyModules) {
      const source = await read(file);
      for (const forbidden of ["setxattr", "removexattr", "chcon"]) {
        expect(source.includes(forbidden)).toBe(false);
      }
    }
  });

  test("both metadata gates consume the single policy owner", async () => {
    expect((await read("src/pipeline_v2_apply_metadata_probe_internal.ts")).includes(
      'from "./pipeline_v2_apply_selinux_policy_internal.ts"',
    )).toBe(true);
    expect((await read("src/pipeline_v2_apply_verify_internal.ts")).includes(
      'from "./pipeline_v2_apply_selinux_policy_internal.ts"',
    )).toBe(true);
  });
});

describe("apply SELinux transport policy: exported-data immutability", () => {
  const bytesOf = (hex: string): Uint8Array => {
    const out = new Uint8Array(hex.length / 2);
    for (let index = 0; index < out.length; index += 1) {
      out[index] = parseInt(hex.slice(index * 2, index * 2 + 2), 16);
    }
    return out;
  };
  const SYSTEM_U_WORKSPACE = bytesOf(
    "73797374656d5f753a6f626a6563745f723a646f636b65725f68656c7065725f776f726b73706163655f743a733000",
  );
  const UNCONFINED_U_WORKSPACE = bytesOf(
    "756e636f6e66696e65645f753a6f626a6563745f723a646f636b65725f68656c7065725f776f726b73706163655f743a733000",
  );
  const SYSTEM_U_RO_PROJECTION = bytesOf(
    "73797374656d5f753a6f626a6563745f723a646f636b65725f68656c7065725f726f5f70726f6a656374696f6e5f743a733000",
  );

  test("mutating the exported allowlist cannot change any predicate decision", () => {
    const probes = [
      SYSTEM_U_WORKSPACE,
      UNCONFINED_U_WORKSPACE,
      SYSTEM_U_RO_PROJECTION,
      bytesOf(
        "756e636f6e66696e65645f753a6f626a6563745f723a646f636b65725f68656c7065725f726f5f70726f6a656374696f6e5f743a733000",
      ),
      bytesOf(
        "73797374656d5f753a6f626a6563745f723a646f636b65725f68656c7065725f72756e74696d655f743a733000",
      ),
      new Uint8Array(0),
    ];
    const before = probes.map((probe) => isTransportOwnedSelinuxValue(probe));
    const attempts: Array<() => unknown> = [
      () => ((TRANSPORT_OWNED_SELINUX_VALUES as unknown as number[][])[0] as number[])[0] = 0x00,
      () => ((TRANSPORT_OWNED_SELINUX_VALUES as unknown as number[][])[1] as number[]).push(1),
      () => ((TRANSPORT_OWNED_SELINUX_VALUES as unknown as { length: number }).length = 99),
      () => (TRANSPORT_OWNED_SELINUX_VALUES as unknown as unknown[]).push([]),
      () => ((TRANSPORT_OWNED_SELINUX_VALUES as unknown as number[][])[2] as number[])[46] = 0x01,
    ];
    for (const attempt of attempts) {
      expect(() => attempt()).toThrow();
    }
    const after = probes.map((probe) => isTransportOwnedSelinuxValue(probe));
    expect(after).toEqual(before);
    expect(after).toEqual([true, true, true, false, false, false]);
  });
});
