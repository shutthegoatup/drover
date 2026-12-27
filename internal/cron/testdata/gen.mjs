// Writes cases.json: the next occurrence cron-parser 5 finds for each expression, zone and
// reference time. A wall-clock time that repeats when clocks go back fires once, unless the
// expression runs every hour, as drover's scheduler does.
//
// npm install cron-parser@5 && node gen.mjs
import { writeFileSync } from "node:fs";
import { CronExpressionParser } from "cron-parser";

const expressions = [
  "*/15 * * * *",
  "17 4 * * *",
  "41 * * * *",
  "* * * * *",
  "53 3 * * *",
  "41 3 * * *",
  "29 * * * *",
  "3 * * * *",
  "30 1 * * *",
  "30 2 * * *",
  "0 * * * *",
  "0 9 * * 1-5",
  "0 0 1 * *",
  "0 12 15 * mon",
  "5,35 */2 * jan-mar *",
  "*/20 * * * * *",
  "0 0 29 2 *",
  "15 2 * * 7",
];

const references = [
  "2026-11-28T09:24:25.505Z",
  "2026-11-28T09:25:00.001Z",
  "2026-11-28T09:25:00.000Z",
  "2026-01-01T00:00:00.000Z",
  "2026-03-08T06:59:59.000Z",
  "2026-03-08T07:30:00.000Z",
  "2026-11-01T05:00:00.000Z",
  "2026-11-01T05:45:00.000Z",
  "2026-11-01T06:30:00.000Z",
  "2028-03-01T00:00:00.000Z",
];

const zones = ["UTC", "America/New_York", "Asia/Kolkata"];

function offsetMinutes(date, timeZone) {
  const name = new Intl.DateTimeFormat("en-US", { timeZone, timeZoneName: "longOffset" })
    .formatToParts(date)
    .find((part) => part.type === "timeZoneName").value;
  const match = name.match(/GMT([+-])(\d{2}):(\d{2})/);
  if (!match) return 0;
  const minutes = Number(match[2]) * 60 + Number(match[3]);
  return match[1] === "-" ? -minutes : minutes;
}

function repeatsLocalTime(date, timeZone) {
  const at = date.getTime();
  const now = offsetMinutes(date, timeZone);
  const shift = offsetMinutes(new Date(at - 3 * 3600 * 1000), timeZone) - now;
  return shift > 0 && offsetMinutes(new Date(at - shift * 60 * 1000), timeZone) - now === shift;
}

const cases = [];
for (const cron of expressions) {
  for (const tz of zones) {
    for (const at of references) {
      const interval = CronExpressionParser.parse(cron, {
        tz,
        strict: false,
        currentDate: new Date(at),
      });
      const everyHour = interval.fields.hour.values.length === 24;
      let next = interval.next().toDate();
      while (!everyHour && repeatsLocalTime(next, tz)) next = interval.next().toDate();
      cases.push({ cron, tz, at, next: next.toISOString() });
    }
  }
}

writeFileSync(new URL("cases.json", import.meta.url), `${JSON.stringify(cases, null, 2)}\n`);
