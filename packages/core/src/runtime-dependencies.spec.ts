import { existsSync, readFileSync, readdirSync } from "node:fs";
import { fileURLToPath } from "node:url";

import { describe, expect, it } from "vitest";

const packagesDir = fileURLToPath(new URL("../../", import.meta.url));

type Manifest = {
  version: string;
  dependencies?: Record<string, string>;
  peerDependencies?: Record<string, string>;
};
const manifest = (path: string): Manifest =>
  JSON.parse(readFileSync(`${packagesDir}${path}/package.json`, "utf8")) as Manifest;

describe("published runtime dependencies", () => {
  // The catalog pins exact versions and lives outside `packages/`, so a bump
  // changes no package file: the Changeset job passes, nothing is released,
  // and npm keeps the old pin. This list lives inside a package on purpose —
  // editing it is what makes CI ask for the changeset.
  it("INVARIANT: a runtime dependency bump needs this list updated, and a changeset with it", () => {
    const installed: Record<string, string> = {};
    for (const name of readdirSync(packagesDir)) {
      // Not everything under packages/ is a package (.DS_Store, say).
      if (!existsSync(`${packagesDir}${name}/package.json`)) continue;
      for (const [dependency, range] of Object.entries(manifest(name).dependencies ?? {})) {
        if (range !== "catalog:") continue;
        installed[dependency] = manifest(`${name}/node_modules/${dependency}`).version;
      }
    }

    expect(
      installed,
      "A dependency the published packages pin has changed. Update this list AND add a changeset (`pnpm changeset`): without a release the bump never reaches npm.",
    ).toEqual({
      "@standard-schema/spec": "1.1.0",
      "@unthrown/standard-schema": "5.12.2",
      "amqp-connection-manager": "5.0.1",
      amqplib: "2.4.0",
      testcontainers: "12.2.1",
    });
  });

  // `@unthrown/standard-schema` is bundled as a dependency and carries its own
  // `unthrown` peer; a looser range here promises versions that do not install.
  it.for(["core", "client", "worker"])(
    "%s declares the unthrown peer range its bundled dependency needs",
    (name) => {
      const needed = manifest("client/node_modules/@unthrown/standard-schema").peerDependencies;

      expect(manifest(name).peerDependencies?.["unthrown"]).toBe(needed?.["unthrown"]);
    },
  );
});
