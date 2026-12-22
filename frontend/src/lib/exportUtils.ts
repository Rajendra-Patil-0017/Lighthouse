/** Zero-dependency client-side JSON/CSV export helpers with CSV formula-injection neutralization. */

const FORMULA_TRIGGER_RE = /^[=+\-@\t\r]/;

export function neutralizeCsvFormula(raw: string): string {
  return FORMULA_TRIGGER_RE.test(raw) ? `'${raw}` : raw;
}

export function formatCsvCell(value: unknown): string {
  if (value === null || value === undefined) {
    return "";
  }
  const str =
    typeof value === "string"
      ? value
      : typeof value === "number" || typeof value === "boolean"
        ? String(value)
        : JSON.stringify(value);
  const safe = neutralizeCsvFormula(str);
  if (safe.includes(",") || safe.includes('"') || safe.includes("\n") || safe.includes("\r")) {
    return `"${safe.replaceAll('"', '""')}"`;
  }
  return safe;
}

export function buildCsvDocument(
  headers: readonly string[],
  rows: readonly (readonly unknown[])[],
  metadataComments: readonly string[] = [],
): string {
  const commentLines = metadataComments.map((line) => `# ${neutralizeCsvFormula(line).replaceAll("\r", " ").replaceAll("\n", " ")}`);
  const headerLine = headers.map((h) => formatCsvCell(h)).join(",");
  const dataLines = rows.map((row) => row.map((cell) => formatCsvCell(cell)).join(","));
  return [...commentLines, headerLine, ...dataLines].join("\r\n");
}

export function triggerBrowserDownload(
  filename: string,
  content: string,
  mimeType: string,
): void {
  const blob = new Blob([content], { type: mimeType });
  const url = URL.createObjectURL(blob);
  const anchor = document.createElement("a");
  anchor.href = url;
  anchor.download = filename;
  document.body.appendChild(anchor);
  anchor.click();
  document.body.removeChild(anchor);
  URL.revokeObjectURL(url);
}
