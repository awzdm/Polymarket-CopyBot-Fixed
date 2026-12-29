import fs from "node:fs";
import path from "node:path";

/** Small synchronous JSON store with atomic rename to avoid half-written state. */
export function readJsonFile<T>(file: string, fallback: T): T {
  try {
    const value = JSON.parse(fs.readFileSync(file, "utf8")) as T;
    return value ?? fallback;
  } catch {
    return fallback;
  }
}

export function writeJsonFileAtomic(file: string, value: unknown): void {
  const dir = path.dirname(file);
  fs.mkdirSync(dir, { recursive: true });
  const tmp = `${file}.${process.pid}.${Date.now()}.tmp`;
  fs.writeFileSync(tmp, JSON.stringify(value), { encoding: "utf8", mode: 0o600 });
  try {
    fs.renameSync(tmp, file);
  } catch (error) {
    try { fs.unlinkSync(tmp); } catch { /* ignore cleanup failure */ }
    throw error;
  }
}
