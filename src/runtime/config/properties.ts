import { parse, stringify } from "yaml";

/** Invalid present value. Missing keys return undefined; values are never logged. */
export class PropertyError extends Error {
  constructor(
    readonly path: string,
    readonly expected: string
  ) {
    super(`property ${JSON.stringify(path)}: expected ${expected}`);
    this.name = "PropertyError";
  }
}

const units: Readonly<Record<string, bigint>> = {
  ns: 1n,
  us: 1000n,
  µs: 1000n,
  μs: 1000n,
  ms: 1000000n,
  s: 1000000000n,
  m: 60000000000n,
  h: 3600000000000n
};

function decimal(value: string): [bigint, bigint] {
  const [mantissa = "", exponentText = "0"] = value.toLowerCase().split("e");
  const [whole = "0", fraction = ""] = mantissa.split(".");
  const exponent = Number(exponentText) - fraction.length;
  const digits = BigInt(`${whole || "0"}${fraction}`);
  return exponent >= 0
    ? [digits * 10n ** BigInt(exponent), 1n]
    : [digits, 10n ** BigInt(-exponent)];
}

/** Duration result is signed nanoseconds. Numbers in configuration mean milliseconds. */
function duration(value: unknown, path: string): bigint {
  let numerator = 0n;
  let denominator = 1n;
  if (typeof value === "bigint") {
    numerator = value * 1000000n;
  } else if (typeof value === "number" && Number.isFinite(value)) {
    const [n, d] = decimal(String(value));
    numerator = n * 1000000n;
    denominator = d;
  } else if (typeof value === "string") {
    let text = value;
    let sign = 1n;
    if (text.startsWith("-") || text.startsWith("+")) {
      if (text.startsWith("-")) sign = -1n;
      text = text.slice(1);
    }
    if (text === "0") return 0n;
    if (!text) throw new PropertyError(path, "duration with units");
    const pattern = /^(\d+(?:\.\d*)?|\.\d+)(ns|us|µs|μs|ms|s|m|h)/;
    while (text) {
      const match = pattern.exec(text);
      if (match?.[1] === undefined || match[2] === undefined)
        throw new PropertyError(path, "duration with units");
      const scale = units[match[2]];
      if (scale === undefined) throw new PropertyError(path, "duration with units");
      const [n, d] = decimal(match[1]);
      if ((n * scale) % d !== 0n) throw new PropertyError(path, "whole nanoseconds");
      numerator = numerator * d + n * scale * denominator;
      denominator *= d;
      text = text.slice(match[0].length);
    }
    numerator *= sign;
  } else throw new PropertyError(path, "duration string or numeric milliseconds");
  if (numerator % denominator !== 0n) throw new PropertyError(path, "whole nanoseconds");
  const result = numerator / denominator;
  if (result < -(1n << 63n) || result >= 1n << 63n)
    throw new PropertyError(path, "signed 64-bit duration");
  return result;
}

/** Typed view of an array element; there is no raw value accessor. */
export class PropertyValue {
  readonly #value: unknown;
  constructor(
    value: unknown,
    readonly path = ""
  ) {
    this.#value = cloneProperty(value);
  }
  isNull(): boolean {
    return this.#value === null;
  }
  string(): string {
    if (typeof this.#value !== "string") throw new PropertyError(this.path, "string");
    return this.#value;
  }
  bool(): boolean {
    if (typeof this.#value !== "boolean") throw new PropertyError(this.path, "boolean");
    return this.#value;
  }
  float64(): number {
    const value = typeof this.#value === "bigint" ? Number(this.#value) : this.#value;
    if (typeof value !== "number" || !Number.isFinite(value))
      throw new PropertyError(this.path, "finite number");
    return value;
  }
  float32(): number {
    const value = Math.fround(this.float64());
    if (!Number.isFinite(value)) throw new PropertyError(this.path, "finite float32");
    return value;
  }
  private integer(bits: number, unsigned: boolean): bigint {
    let value: bigint;
    if (typeof this.#value === "bigint") value = this.#value;
    else if (typeof this.#value === "number" && Number.isSafeInteger(this.#value))
      value = BigInt(this.#value);
    else throw new PropertyError(this.path, "integer without precision loss");
    const lower = unsigned ? 0n : -(1n << BigInt(bits - 1));
    const upper = (1n << BigInt(unsigned ? bits : bits - 1)) - 1n;
    if (value < lower || value > upper)
      throw new PropertyError(this.path, `${unsigned ? "u" : ""}int${String(bits)}`);
    return value;
  }
  int(): number {
    const value = this.int64();
    const n = Number(value);
    if (!Number.isSafeInteger(n)) throw new PropertyError(this.path, "safe integer");
    return n;
  }
  uint(): number {
    const value = this.uint64();
    const n = Number(value);
    if (!Number.isSafeInteger(n)) throw new PropertyError(this.path, "safe unsigned integer");
    return n;
  }
  int8(): number {
    return Number(this.integer(8, false));
  }
  int16(): number {
    return Number(this.integer(16, false));
  }
  int32(): number {
    return Number(this.integer(32, false));
  }
  int64(): bigint {
    return this.integer(64, false);
  }
  uint8(): number {
    return Number(this.integer(8, true));
  }
  uint16(): number {
    return Number(this.integer(16, true));
  }
  uint32(): number {
    return Number(this.integer(32, true));
  }
  uint64(): bigint {
    return this.integer(64, true);
  }
  duration(): bigint {
    return duration(this.#value, this.path);
  }
  object(): Properties {
    if (this.#value === null || typeof this.#value !== "object" || Array.isArray(this.#value))
      throw new PropertyError(this.path, "object");
    return new Properties(this.#value as Record<string, unknown>, this.path);
  }
  array(): readonly PropertyValue[] {
    if (!Array.isArray(this.#value)) throw new PropertyError(this.path, "array");
    return Object.freeze(
      this.#value.map(
        (value: unknown, index: number) =>
          new PropertyValue(value, `${this.path}[${String(index)}]`)
      )
    );
  }
}

/** Immutable configuration properties. Arbitrary names and nested values remain
 * supported. Without a fallback, missing keys return undefined; wrong types throw PropertyError.
 * Duration returns bigint nanoseconds; numeric input means milliseconds.
 */
export class Properties {
  /** Lossless wire encoding; no untyped value accessor is exposed. */
  serialize(): string {
    return stringify(this.#values);
  }
  static deserialize(encoded: string): Properties {
    const value: unknown = normalizePropertyNumbers(
      parse(encoded, { intAsBigInt: true }) as unknown
    );
    if (value === null || typeof value !== "object" || Array.isArray(value))
      throw new PropertyError("", "property mapping");
    return new Properties(value as Record<string, unknown>);
  }

  readonly #values: Readonly<Record<string, unknown>>;
  constructor(
    values: Readonly<Record<string, unknown>> = {},
    private readonly path = ""
  ) {
    this.#values = cloneProperty(values) as Readonly<Record<string, unknown>>;
  }
  keys(): readonly string[] {
    return Object.keys(this.#values).sort();
  }
  has(name: string): boolean {
    return Object.hasOwn(this.#values, name);
  }
  isNull(name: string): boolean {
    return this.has(name) && this.#values[name] === null;
  }
  private value(name: string): PropertyValue | undefined {
    return this.has(name)
      ? new PropertyValue(this.#values[name], this.path ? `${this.path}.${name}` : name)
      : undefined;
  }
  /** Fallback only for a missing key; present null or invalid values still throw. */
  string(name: string): string | undefined;
  string(name: string, defaultValue: string): string;
  string(name: string, defaultValue?: string): string | undefined {
    const value = this.value(name);
    return value === undefined ? defaultValue : value.string();
  }
  /** Fallback only for a missing key; present null or invalid values still throw. */
  bool(name: string): boolean | undefined;
  bool(name: string, defaultValue: boolean): boolean;
  bool(name: string, defaultValue?: boolean): boolean | undefined {
    const value = this.value(name);
    return value === undefined ? defaultValue : value.bool();
  }
  /** Fallback only for a missing key; present null or invalid values still throw. */
  int(name: string): number | undefined;
  int(name: string, defaultValue: number): number;
  int(name: string, defaultValue?: number): number | undefined {
    const value = this.value(name);
    return value === undefined ? defaultValue : value.int();
  }
  uint(name: string): number | undefined {
    return this.value(name)?.uint();
  }
  int8(name: string): number | undefined {
    return this.value(name)?.int8();
  }
  int16(name: string): number | undefined {
    return this.value(name)?.int16();
  }
  int32(name: string): number | undefined {
    return this.value(name)?.int32();
  }
  int64(name: string): bigint | undefined {
    return this.value(name)?.int64();
  }
  uint8(name: string): number | undefined {
    return this.value(name)?.uint8();
  }
  uint16(name: string): number | undefined {
    return this.value(name)?.uint16();
  }
  uint32(name: string): number | undefined {
    return this.value(name)?.uint32();
  }
  uint64(name: string): bigint | undefined {
    return this.value(name)?.uint64();
  }
  float32(name: string): number | undefined {
    return this.value(name)?.float32();
  }
  float64(name: string): number | undefined {
    return this.value(name)?.float64();
  }
  /** Fallback only for a missing key; present null or invalid values still throw. */
  duration(name: string): bigint | undefined;
  duration(name: string, defaultValue: bigint): bigint;
  duration(name: string, defaultValue?: bigint): bigint | undefined {
    const value = this.value(name);
    return value === undefined ? defaultValue : value.duration();
  }
  object(name: string): Properties | undefined {
    return this.value(name)?.object();
  }
  array(name: string): readonly PropertyValue[] | undefined {
    return this.value(name)?.array();
  }
}

function cloneProperty(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(cloneProperty);
  if (value !== null && typeof value === "object")
    return Object.fromEntries(
      Object.entries(value).map(([key, item]: [string, unknown]) => [key, cloneProperty(item)])
    );
  return value;
}
function normalizePropertyNumbers(value: unknown): unknown {
  if (typeof value === "bigint") {
    const number = Number(value);
    return Number.isSafeInteger(number) ? number : value;
  }
  if (Array.isArray(value)) return value.map(normalizePropertyNumbers);
  if (value !== null && typeof value === "object")
    return Object.fromEntries(
      Object.entries(value).map(([key, item]: [string, unknown]) => [
        key,
        normalizePropertyNumbers(item)
      ])
    );
  return value;
}
