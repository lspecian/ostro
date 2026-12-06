// UTF-8 codec and well-formedness checks. QuickJS has no TextEncoder/TextDecoder
// (measured in S9), so the SDK ships its own.
//
// WIT strings are Unicode scalar values (PF-W4): QuickJS traps on a lone surrogate and
// StarlingMonkey silently replaces it, so every string is checked before it crosses the
// boundary and a lone surrogate raises a non-retryable `invalid_string`.

import { InvalidStringError } from "./errors.ts";

type WellFormed = { isWellFormed?: () => boolean };

/** True if `s` has no lone surrogate. Uses `String.prototype.isWellFormed` when present. */
export function isWellFormed(s: string): boolean {
  const native = (String.prototype as WellFormed).isWellFormed;
  if (typeof native === "function") return native.call(s);
  return scanWellFormed(s);
}

// A lone surrogate: a high surrogate not followed by a low one, or a low surrogate not
// preceded by a high one. Without the `u` flag the pattern works on UTF-16 code units. The
// regex engine is native code, so this scan costs far less guest fuel per byte than a loop
// written in JS (S9-class interpreters burn thousands of Wasm instructions per JS iteration).
const LONE_SURROGATE = /[\ud800-\udbff](?![\udc00-\udfff])|(?<![\ud800-\udbff])[\udc00-\udfff]/;

/** The surrogate scan used when `isWellFormed` is missing (exported for tests). */
export function scanWellFormed(s: string): boolean {
  return !LONE_SURROGATE.test(s);
}

/** Throw `InvalidStringError` if `s` is not a well-formed string; `what` names it. */
export function checkString(s: string, what: string): string {
  if (typeof s !== "string") throw new TypeError(`${what} must be a string`);
  if (!isWellFormed(s)) throw new InvalidStringError(`${what} contains a lone surrogate (strings must be Unicode scalar values)`);
  return s;
}

/** Encode `s` as UTF-8. A lone surrogate raises `InvalidStringError`. */
export function encodeUtf8(s: string): Uint8Array {
  // Fast path (payload sizes): the engine's native `encodeURIComponent` does the UTF-8
  // transcoding and `unescape` turns the percent-escapes into a binary string with one
  // char per byte, so the only per-byte JS work left is the copy loop below. It throws
  // `URIError` on a lone surrogate; fall through to the slow path for the exact error.
  if (s.length >= FAST_MIN) {
    let bin: string | undefined;
    try {
      bin = unescape(encodeURIComponent(s));
    } catch {
      bin = undefined;
    }
    if (bin !== undefined) {
      const n = bin.length;
      const out = new Uint8Array(n);
      // Unrolled: the interpreter's loop bookkeeping (compare, increment, jump) costs as
      // much as the copy itself, so eight bytes per iteration cuts the per-byte fuel.
      let i = 0;
      const m = n - (n % 8);
      for (; i < m; i += 8) {
        out[i] = bin.charCodeAt(i);
        out[i + 1] = bin.charCodeAt(i + 1);
        out[i + 2] = bin.charCodeAt(i + 2);
        out[i + 3] = bin.charCodeAt(i + 3);
        out[i + 4] = bin.charCodeAt(i + 4);
        out[i + 5] = bin.charCodeAt(i + 5);
        out[i + 6] = bin.charCodeAt(i + 6);
        out[i + 7] = bin.charCodeAt(i + 7);
      }
      for (; i < n; i++) out[i] = bin.charCodeAt(i);
      return out;
    }
  }
  return encodeUtf8Slow(s);
}

/** Reference encoder: a per-code-point loop. Exported for tests. */
export function encodeUtf8Slow(s: string): Uint8Array {
  const out = new Uint8Array(s.length * 3);
  let n = 0;
  for (let i = 0; i < s.length; i++) {
    let c = s.charCodeAt(i);
    if (c >= 0xd800 && c <= 0xdfff) {
      const d = i + 1 < s.length ? s.charCodeAt(i + 1) : 0;
      if (c >= 0xdc00 || d < 0xdc00 || d > 0xdfff) {
        throw new InvalidStringError("string contains a lone surrogate (strings must be Unicode scalar values)");
      }
      c = 0x10000 + ((c - 0xd800) << 10) + (d - 0xdc00);
      i++;
    }
    if (c < 0x80) {
      out[n++] = c;
    } else if (c < 0x800) {
      out[n++] = 0xc0 | (c >> 6);
      out[n++] = 0x80 | (c & 63);
    } else if (c < 0x10000) {
      out[n++] = 0xe0 | (c >> 12);
      out[n++] = 0x80 | ((c >> 6) & 63);
      out[n++] = 0x80 | (c & 63);
    } else {
      out[n++] = 0xf0 | (c >> 18);
      out[n++] = 0x80 | ((c >> 12) & 63);
      out[n++] = 0x80 | ((c >> 6) & 63);
      out[n++] = 0x80 | (c & 63);
    }
  }
  return out.slice(0, n);
}

// Below this size the slow paths are as cheap as the fast ones and trivially correct.
const FAST_MIN = 256;

const CHUNK = 4096;

/**
 * Decode UTF-8. Malformed sequences (bad continuation bytes, overlong forms, surrogate
 * code points, values above U+10FFFF, truncation) decode as U+FFFD, like TextDecoder.
 */
export function decodeUtf8(b: Uint8Array): string {
  if (b.length < FAST_MIN) return decodeUtf8Slow(b);
  // Fast path (payload sizes): chunks are turned into a Latin-1 string by the native
  // `String.fromCharCode.apply`; an all-ASCII chunk is done, a chunk with multi-byte
  // sequences goes through the native `decodeURIComponent(escape(..))`, which throws
  // `URIError` on any malformed sequence (then that chunk takes the slow path, so U+FFFD
  // substitution is identical). A chunk never ends inside a multi-byte sequence.
  const n = b.length;
  const parts: string[] = [];
  let i = 0;
  while (i < n) {
    let end = i + FAST_CHUNK < n ? i + FAST_CHUNK : n;
    if (end < n) {
      let back = 0;
      while (back < 3 && end > i + 1 && (b[end] & 0xc0) === 0x80) {
        end--;
        back++;
      }
    }
    const sub = b.subarray(i, end);
    const latin = String.fromCharCode.apply(null, sub as unknown as number[]);
    if (!NON_ASCII.test(latin)) {
      parts.push(latin);
    } else {
      let text: string | undefined;
      try {
        text = decodeURIComponent(escape(latin));
      } catch {
        text = undefined;
      }
      parts.push(text !== undefined ? text : decodeUtf8Slow(sub));
    }
    i = end;
  }
  return parts.join("");
}

const FAST_CHUNK = 4096;
const NON_ASCII = /[\x80-\xff]/;

/** Reference decoder: a per-byte loop. Exported for tests. */
export function decodeUtf8Slow(b: Uint8Array): string {
  const parts: string[] = [];
  const units: number[] = [];
  const flush = (): void => {
    parts.push(String.fromCharCode.apply(null, units));
    units.length = 0;
  };
  let i = 0;
  while (i < b.length) {
    const x = b[i];
    let cp = 0xfffd;
    let len = 1;
    if (x < 0x80) {
      cp = x;
    } else if (x >= 0xc2 && x < 0xe0) {
      if (i + 1 < b.length && (b[i + 1] & 0xc0) === 0x80) {
        cp = ((x & 31) << 6) | (b[i + 1] & 63);
        len = 2;
      }
    } else if (x >= 0xe0 && x < 0xf0) {
      if (i + 2 < b.length && (b[i + 1] & 0xc0) === 0x80 && (b[i + 2] & 0xc0) === 0x80) {
        const v = ((x & 15) << 12) | ((b[i + 1] & 63) << 6) | (b[i + 2] & 63);
        if (v >= 0x800 && (v < 0xd800 || v > 0xdfff)) {
          cp = v;
          len = 3;
        }
      }
    } else if (x >= 0xf0 && x < 0xf5) {
      if (
        i + 3 < b.length &&
        (b[i + 1] & 0xc0) === 0x80 &&
        (b[i + 2] & 0xc0) === 0x80 &&
        (b[i + 3] & 0xc0) === 0x80
      ) {
        const v = ((x & 7) << 18) | ((b[i + 1] & 63) << 12) | ((b[i + 2] & 63) << 6) | (b[i + 3] & 63);
        if (v >= 0x10000 && v <= 0x10ffff) {
          cp = v;
          len = 4;
        }
      }
    }
    i += len;
    if (cp >= 0x10000) {
      const v = cp - 0x10000;
      units.push(0xd800 + (v >> 10), 0xdc00 + (v & 0x3ff));
    } else {
      units.push(cp);
    }
    if (units.length >= CHUNK) flush();
  }
  if (units.length > 0 || parts.length === 0) flush();
  return parts.join("");
}
