import { createWriteStream } from "node:fs";
import { once } from "node:events";
import process from "node:process";

const output = process.argv[2] ?? "/tmp/lab-data/events.csv";

const targetBytes = Number(process.argv[3] ?? "200000000");

if (!Number.isSafeInteger(targetBytes) || targetBytes < 1) {
  throw new Error("targetBytes must be a positive integer");
}

const types = ["view", "click", "add_to_cart", "purchase", "refund"];
const file = createWriteStream(output, { encoding: "utf8" });

let bytes = 0;
let index = 0;

async function write(chunk: string): Promise<void> {
  bytes += Buffer.byteLength(chunk);

  if (!file.write(chunk)) {
    await once(file, "drain");
  }
}

while (bytes < targetBytes) {
  let batch = "";
  let batchBytes = 0;

  for (let n = 0; n < 10_000 && bytes + batchBytes < targetBytes; n++) {
    const type = types[index % types.length];

    const cents =
      type === "view" || type === "click" ? 0 : (index * 17) % 50_000;
    const amount = `${Math.floor(cents / 100)}.${String(cents % 100).padStart(2, "0")}`;

    const day = String(1 + (index % 27)).padStart(2, "0");

    const row = `evt-${index},${1 + (index % 100_000)},${type},2026-11-${day}T12:00:00Z,${amount}\n`;

    batch += row;
    batchBytes += Buffer.byteLength(row);
    index++;
  }

  await write(batch);
}

for (let n = 0; n < 10; n++) {
  await write(`broken-row-${n}\n`);
}

file.end();

await once(file, "finish");

console.log(
  `generated ${output}: ${bytes} bytes, ${index} valid rows, 10 invalid rows`,
);
