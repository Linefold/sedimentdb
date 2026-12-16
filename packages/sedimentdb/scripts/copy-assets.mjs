// After tsc: the release wasm next to package.json, and the repository's README and licenses for the tarball.
import fs from "node:fs";

const here = new URL("../", import.meta.url), repo = new URL("../../", here);
const wasm = new URL("target/wasm32-unknown-unknown/release/sedimentdb_wasm.wasm", repo);
if (!fs.existsSync(wasm)) throw new Error(`missing ${wasm.pathname}: run cargo build --release --target wasm32-unknown-unknown at the repository root`);
fs.copyFileSync(wasm, new URL("sedimentdb.wasm", here));
for (const f of ["README.md", "LICENSE-MIT", "LICENSE-APACHE"]) fs.copyFileSync(new URL(f, repo), new URL(f, here));
