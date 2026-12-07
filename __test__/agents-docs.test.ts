// Agent docs (`agents/`, 1.0.0): every source file has a doc that names its
// exports, and `agents/llms.txt` links every doc. The checker runs as a
// subprocess so the scripts stay out of the source coverage.
import { expect, test } from "bun:test";
import { resolve } from "node:path";

test("the agent docs match the source (check:agents)", () => {
  const result = Bun.spawnSync({
    cmd: ["bun", "run", "scripts/check-agents.ts"],
    cwd: resolve(import.meta.dir, ".."),
    stdout: "pipe",
    stderr: "pipe",
  });
  const output = `${result.stdout.toString()}${result.stderr.toString()}`;
  expect(output).toContain("Agent docs OK");
  expect(result.exitCode).toBe(0);
});
