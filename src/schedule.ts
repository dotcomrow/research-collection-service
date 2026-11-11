import { CronExpressionParser } from "cron-parser";

const units: Record<string, number> = { s: 1000, m: 60_000, h: 3_600_000, d: 86_400_000 };

export function intervalMilliseconds(expression: string): number {
  const trimmed = expression.trim();
  if (/^\d+$/.test(trimmed)) return Number(trimmed) * 1000;
  const match = trimmed.match(/^(\d+)([smhd])$/i);
  if (!match) throw new Error("interval must be seconds or use s, m, h, or d");
  const amount = Number(match[1]);
  if (amount < 1) throw new Error("interval must be positive");
  return amount * units[match[2]!.toLowerCase()]!;
}

export function nextRunAt(type: string, expression: string | null, timezone: string, from = new Date()): Date | null {
  if (type === "manual") return null;
  if (!expression) throw new Error(`${type} schedule requires an expression`);
  if (type === "interval") return new Date(from.getTime() + intervalMilliseconds(expression));
  if (type === "cron") return CronExpressionParser.parse(expression, { currentDate: from, tz: timezone }).next().toDate();
  throw new Error(`unsupported schedule type ${type}`);
}
