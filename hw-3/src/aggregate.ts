import { createInterface } from "node:readline";
import process from "node:process";

const final = process.argv.includes("--final");
const lines = createInterface({ input: process.stdin, crlfDelay: Infinity });

let currentType: string | null = null;

let count = 0;
let cents = 0;

function emit(): void {
  if (currentType === null) {
    return;
  }

  const amount = final
    ? `${Math.floor(cents / 100)}.${String(cents % 100).padStart(2, "0")}`
    : String(cents);

  process.stdout.write(`${currentType}\t${count},${amount}\n`);
}

for await (const line of lines) {
  const match = line.match(/^([^\t]+)\t(\d+),(\d+)$/);

  if (!match) {
    throw new Error(`bad mapper/combiner output: ${line}`);
  }

  const [, type, rowCount, rowCents] = match;

  const nextCount = Number(rowCount);
  const nextCents = Number(rowCents);

  if (!Number.isSafeInteger(nextCount) || !Number.isSafeInteger(nextCents)) {
    throw new Error(`unsafe aggregate value: ${line}`);
  }

  if (currentType !== type) {
    emit();
    currentType = type;
    count = 0;
    cents = 0;
  }

  count += nextCount;
  cents += nextCents;

  if (!Number.isSafeInteger(count) || !Number.isSafeInteger(cents)) {
    throw new Error(`aggregate overflow for ${type}`);
  }
}

emit();
