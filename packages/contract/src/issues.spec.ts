import { describe, expect, it } from "vitest";

import { formatIssue, summarizeIssues } from "./issues.js";

describe("formatIssue", () => {
  it("renders path segments joined with dots", () => {
    expect(formatIssue({ message: "expected string", path: ["order", "id"] })).toBe(
      "order.id: expected string",
    );
  });

  it("handles PathSegment objects with a key property", () => {
    expect(formatIssue({ message: "required", path: [{ key: "items" }, { key: 0 }] })).toBe(
      "items.0: required",
    );
  });

  it("renders root-level issues as the bare message", () => {
    expect(formatIssue({ message: "invalid payload" })).toBe("invalid payload");
    expect(formatIssue({ message: "invalid payload", path: [] })).toBe("invalid payload");
  });
});

describe("formatIssue length cap", () => {
  // Validators quote the offending input: a 1 MB string yields a 1 MB
  // message, which then rides into logs, span status and exception events.
  it("truncates an issue that echoes a huge input", () => {
    const rendered = formatIssue({ message: `received "${"x".repeat(1_000_000)}"`, path: ["id"] });

    expect(rendered.length).toBeLessThanOrEqual(257);
    expect(rendered.startsWith('id: received "xxx')).toBe(true);
    expect(rendered.endsWith("…")).toBe(true);
  });

  // A record key is payload data too, and must not push the reason out.
  it("keeps the message when the path alone is over the cap", () => {
    const rendered = formatIssue({ message: "required", path: ["k".repeat(1_000)] });

    expect(rendered.endsWith("…: required")).toBe(true);
    expect(rendered.length).toBeLessThan(120);
  });

  it("never cuts through a surrogate pair", () => {
    const rendered = formatIssue({ message: `${"x".repeat(255)}😀 and more` });

    expect(rendered).toBe(`${"x".repeat(255)}…`);
  });

  it("leaves an ordinary issue untouched", () => {
    expect(formatIssue({ message: "expected string", path: ["id"] })).toBe("id: expected string");
  });
});

describe("summarizeIssues", () => {
  it("joins issues with semicolons up to the limit", () => {
    const issues = [
      { message: "a is required", path: ["a"] },
      { message: "b is required", path: ["b"] },
    ];
    expect(summarizeIssues(issues)).toBe("a: a is required; b: b is required");
  });

  it("truncates with a (+N more) suffix beyond the limit", () => {
    const issues = [1, 2, 3, 4, 5].map((n) => ({ message: `issue ${n}` }));
    expect(summarizeIssues(issues, 2)).toBe("issue 1; issue 2 (+3 more)");
  });

  it("is defensive on empty input", () => {
    expect(summarizeIssues([])).toBe("no issues");
  });
});
