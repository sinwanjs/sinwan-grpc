import { $ } from "bun";
import { rm } from "node:fs/promises";

await rm("./dist", { recursive: true, force: true });
await $`bunx tsc -p tsconfig.build.json`;
// Agent docs: each dist/*.d.ts names its doc in agents/ (first line).
await $`bun run scripts/write-agent-pointers.ts`;

await Bun.build({
  entrypoints: ["./src/index.ts"],
  outdir: "./dist",
  minify: true,
  target: "bun",
  packages: "external",
  // Bun.build inlines `process.env.NODE_ENV` ("development") by default,
  // which would remove production error masking from the bundle. Keep it a
  // runtime read (same fix as sinwan-engine 3.2.0).
  define: { "process.env.NODE_ENV": "process.env.NODE_ENV" },
});

// Guard: the bundle must still read NODE_ENV at runtime.
const bundle = await Bun.file("./dist/index.js").text();
if (!bundle.includes("process.env.NODE_ENV") && !bundle.includes('process.env["NODE_ENV"]')) {
  throw new Error("dist/index.js no longer reads NODE_ENV at runtime; production error masking would be lost.");
}
