import { createHash, randomBytes } from "node:crypto";
import { readFileSync, writeFileSync, mkdirSync } from "node:fs";
import { TOKEN_DOMAIN } from "./config.ts";

/** Hex sha256. */
export function sha256Hex(data: Uint8Array | string): string {
  return createHash("sha256").update(data).digest("hex");
}

const B58_ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";

/** Minimal base58 encoding (Bitcoin/Monero alphabet). */
export function base58Encode(data: Uint8Array): string {
  let nums = Array.from(data);
  let out = "";
  while (nums.length > 0) {
    const rest: number[] = [];
    let rem = 0;
    for (const n of nums) {
      const cur = rem * 256 + n;
      const q = Math.floor(cur / 58);
      rem = cur % 58;
      if (rest.length > 0 || q !== 0) rest.push(q);
    }
    out += B58_ALPHABET[rem];
    nums = rest;
  }
  let zeros = 0;
  for (const b of data) {
    if (b !== 0) break;
    zeros++;
  }
  return "1".repeat(zeros) + out.split("").reverse().join("");
}

/** Random url-safe id, e.g. for invoice ids. */
export function newId(bytes = 8): string {
  return randomBytes(bytes).toString("base64url");
}

/** Load-or-create a 32-byte secret from a file (mode 0600), for token
 *  derivation. */
export function loadOrCreateSecret(pathStr: string, create: () => Uint8Array): Uint8Array {
  try {
    const buf = readFileSync(pathStr);
    if (buf.length === 32) return new Uint8Array(buf);
  } catch {
    /* fall through to create */
  }
  const secret = create();
  const dir = pathStr.slice(0, pathStr.lastIndexOf("/"));
  if (dir) mkdirSync(dir, { recursive: true });
  writeFileSync(pathStr, Buffer.from(secret), { mode: 0o600 });
  return secret;
}

/** Derive the raw token for an invoice: sub_ + base58(SHA-256(secret ‖
 *  domain ‖ invoice_id)) — the scheme from spec/storefront.md, so Stage 1
 *  tokens are interchangeable with the Stage 0 derivation. */
export function deriveToken(secret: Uint8Array, invoiceId: string): string {
  const h = createHash("sha256").update(secret).update(TOKEN_DOMAIN).update(invoiceId).digest();
  return "sub_" + base58Encode(new Uint8Array(h));
}