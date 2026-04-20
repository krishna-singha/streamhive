export const PREVIEW_LIMIT_BYTES = 64 * 1024;

const utf8Decoder = new TextDecoder("utf-8", { fatal: false });
const utf8Encoder = new TextEncoder();

export function bytesToUtf8(bytes: number[] | Uint8Array): string {
  const arr = bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes);
  return utf8Decoder.decode(arr);
}

export function utf8ToBytes(text: string): number[] {
  return Array.from(utf8Encoder.encode(text));
}

export function bytesToBase64(bytes: number[]): string {
  const arr = new Uint8Array(bytes);
  let binary = "";
  const chunkSize = 0x8000;
  for (let i = 0; i < arr.length; i += chunkSize) {
    binary += String.fromCharCode(...arr.subarray(i, i + chunkSize));
  }
  return btoa(binary);
}

export function bytesToHexDump(bytes: number[], limit = 4096): string {
  const slice = bytes.slice(0, limit);
  const lines: string[] = [];
  for (let offset = 0; offset < slice.length; offset += 16) {
    const row = slice.slice(offset, offset + 16);
    const hex = row
      .map((b) => b.toString(16).padStart(2, "0"))
      .join(" ")
      .padEnd(47, " ");
    const ascii = row
      .map((b) => (b >= 32 && b <= 126 ? String.fromCharCode(b) : "."))
      .join("");
    lines.push(`${offset.toString(16).padStart(8, "0")}  ${hex}  |${ascii}|`);
  }
  if (bytes.length > limit) {
    lines.push(`... (${bytes.length - limit} more bytes truncated)`);
  }
  return lines.join("\n");
}

export function tryPrettyJson(bytes: number[]): string | null {
  try {
    const text = bytesToUtf8(bytes);
    const parsed = JSON.parse(text);
    return JSON.stringify(parsed, null, 2);
  } catch {
    return null;
  }
}

export function formatBytes(n: number): string {
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KiB`;
  return `${(n / (1024 * 1024)).toFixed(2)} MiB`;
}

export function formatTimestamp(ts?: number | null): string {
  if (ts == null) return "—";
  try {
    return new Date(ts).toISOString().replace("T", " ").replace("Z", "");
  } catch {
    return String(ts);
  }
}
