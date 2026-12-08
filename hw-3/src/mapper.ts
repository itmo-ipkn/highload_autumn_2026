import { createInterface } from "node:readline";
import process from "node:process";

const types = new Set(["view", "click", "add_to_cart", "purchase", "refund"]);
const lines = createInterface({ input: process.stdin, crlfDelay: Infinity });

for await (const line of lines) {
  const fields = line.split(",");

  const [eventId, userId, type, producedAt, amount] = fields;

  const amountMatch = amount?.match(/^(\d+)\.(\d{2})$/);

  const cents = amountMatch
    ? Number(amountMatch[1]) * 100 + Number(amountMatch[2])
    : NaN;

  const valid =
    fields.length === 5 &&
    Boolean(eventId) &&
    /^[1-9]\d*$/.test(userId ?? "") &&
    Number.isSafeInteger(Number(userId)) &&
    types.has(type) &&
    /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$/.test(producedAt ?? "") &&
    !Number.isNaN(Date.parse(producedAt ?? "")) &&
    Number.isSafeInteger(cents);

  if (!valid) {
    process.stderr.write("reporter:counter:InvalidRows,Skipped,1\n");
    continue;
  }

  if (!process.stdout.write(`${type}\t1,${cents}\n`))
    await new Promise<void>((resolve) => process.stdout.once("drain", resolve));
}
