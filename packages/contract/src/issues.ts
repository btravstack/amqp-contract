import type { StandardSchemaV1 } from "@standard-schema/spec";

/**
 * Cap on one rendered issue, in characters. Validators quote the offending
 * input (`received "<the whole string>"`), so an uncapped issue carries the
 * payload — megabytes of it, personal data included — into logs and spans.
 */
const MAX_ISSUE_LENGTH = 256;

/** Cap on the path's share of it — a record key comes from the payload too. */
const MAX_PATH_LENGTH = 96;

/** Cut to `max` characters, never through a surrogate pair (an emoji). */
const truncate = (text: string, max: number): string =>
  text.length > max ? `${text.slice(0, max).replace(/[\uD800-\uDBFF]$/, "")}…` : text;

/**
 * Render a single Standard Schema issue as `path.to.field: message` (or just
 * the message for root-level issues). Path segments may be raw property keys
 * or `{ key }` objects per the Standard Schema spec; both are handled.
 *
 * Single source of truth for issue rendering across the client and worker —
 * mirrors temporal-contract's shared formatter (org DNA).
 */
export function formatIssue(issue: StandardSchemaV1.Issue): string {
  const path = (issue.path ?? [])
    .map((segment) =>
      typeof segment === "object" && segment !== null && "key" in segment
        ? String(segment.key)
        : String(segment),
    )
    .join(".");
  const rendered =
    path.length > 0 ? `${truncate(path, MAX_PATH_LENGTH)}: ${issue.message}` : issue.message;
  return truncate(rendered, MAX_ISSUE_LENGTH);
}

/**
 * Render a list of Standard Schema issues as a single human-readable line:
 * the first `limit` issues joined with `; `, plus a `(+N more)` suffix when
 * truncated. Empty input renders as `"no issues"` (defensive — validation
 * failures always carry at least one issue).
 */
export function summarizeIssues(issues: readonly StandardSchemaV1.Issue[], limit = 3): string {
  if (issues.length === 0) {
    return "no issues";
  }
  const shown = issues.slice(0, limit).map(formatIssue).join("; ");
  const hidden = issues.length - limit;
  return hidden > 0 ? `${shown} (+${hidden} more)` : shown;
}
