// Build (and optionally serve) the example: static files + the bundled app into dist/, plus sedimentdb's worker and
// wasm copied next to them exactly as they are laid out in the package (dist/sedimentdb/{dist/…, sedimentdb.wasm}).
//   node build.mjs               build once (minified)
//   node build.mjs --serve       build, rebuild on change, serve dist/ on http://localhost:8080
//   node build.mjs --serve-only  serve an existing dist/
import * as esbuild from "esbuild";
import fs from "node:fs";

const serve = process.argv.includes("--serve"), only = process.argv.includes("--serve-only");
const port = Number(process.env.PORT ?? 8080);

if (!only) {
  fs.rmSync("dist", { recursive: true, force: true });
  fs.cpSync("static", "dist", { recursive: true });
  // The worker module imports its siblings by relative URL, so copy the package's whole dist/ folder.
  fs.cpSync("node_modules/sedimentdb/dist", "dist/sedimentdb/dist", { recursive: true, filter: f => !f.endsWith(".d.ts") });
  fs.cpSync("node_modules/sedimentdb/sedimentdb.wasm", "dist/sedimentdb/sedimentdb.wasm");
}
const options = { entryPoints: ["src/main.ts"], bundle: true, format: "esm", target: "es2022", outfile: "dist/app.js", sourcemap: true, minify: !serve, logLevel: "info" };
if (only) {
  const ctx = await esbuild.context({});
  await ctx.serve({ servedir: "dist", port });
  console.log(`serving dist/ on http://localhost:${port}`);
} else if (serve) {
  const ctx = await esbuild.context(options);
  await ctx.watch();
  await ctx.serve({ servedir: "dist", port });
  console.log(`http://localhost:${port}`);
} else {
  await esbuild.build(options);
}
