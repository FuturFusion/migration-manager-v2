// Prints, as JSON, every module that the non-test sources under src/ import (run from ui/ after yarn install).
const fs = require("node:fs");
const ts = require(require.resolve("typescript", { paths: [process.cwd()] }));

const imports = new Set();
for (const file of fs.readdirSync("src", { recursive: true })) {
  if (file.startsWith("test/") || /\.(test|spec)\.[cm]?[jt]sx?$/.test(file)) continue;
  if (!/\.[cm]?[jt]sx?$/.test(file)) continue;
  const text = fs.readFileSync("src/" + file, "utf8");
  for (const ref of ts.preProcessFile(text, true, true).importedFiles) imports.add(ref.fileName);
}

process.stdout.write(JSON.stringify([...imports].sort()) + "\n");
