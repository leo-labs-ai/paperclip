import { existsSync, readFileSync } from "node:fs";

/** The fork doesn't carry the upstream release and merge queue workflows. */
export function readUpstreamWorkflow(name: string): string | null {
  const file = new URL(`../../../../.github/workflows/${name}`, import.meta.url);
  if (process.env.GITHUB_REPOSITORY !== "paperclipai/paperclip" && !existsSync(file)) return null;
  return readFileSync(file, "utf8");
}
