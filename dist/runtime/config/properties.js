import { parse, stringify } from "yaml";
/** Invalid present value. Missing keys return undefined; values are never logged. */
export class PropertyError extends Error {
    path;
    expected;
    constructor(path, expected) {
        super(`property ${JSON.stringify(path)}: expected ${expected}`);
        this.path = path;
        this.expected = expected;
        this.name = "PropertyError";
    }
}
const units = {
    ns: 1n,
    us: 1000n,
    µs: 1000n,
    μs: 1000n,
    ms: 1000000n,
    s: 1000000000n,
    m: 60000000000n,
    h: 3600000000000n
};
function decimal(value) {
    const [mantissa = "", exponentText = "0"] = value.toLowerCase().split("e");
    const [whole = "0", fraction = ""] = mantissa.split(".");
    const exponent = Number(exponentText) - fraction.length;
    const digits = BigInt(`${whole || "0"}${fraction}`);
    return exponent >= 0
        ? [digits * 10n ** BigInt(exponent), 1n]
        : [digits, 10n ** BigInt(-exponent)];
}
/** Duration result is signed nanoseconds. Numbers in configuration mean milliseconds. */
function duration(value, path) {
    let numerator = 0n;
    let denominator = 1n;
    if (typeof value === "bigint") {
        numerator = value * 1000000n;
    }
    else if (typeof value === "number" && Number.isFinite(value)) {
        const [n, d] = decimal(String(value));
        numerator = n * 1000000n;
        denominator = d;
    }
    else if (typeof value === "string") {
        let text = value;
        let sign = 1n;
        if (text.startsWith("-") || text.startsWith("+")) {
            if (text.startsWith("-"))
                sign = -1n;
            text = text.slice(1);
        }
        if (text === "0")
            return 0n;
        if (!text)
            throw new PropertyError(path, "duration with units");
        const pattern = /^(\d+(?:\.\d*)?|\.\d+)(ns|us|µs|μs|ms|s|m|h)/;
        while (text) {
            const match = pattern.exec(text);
            if (match?.[1] === undefined || match[2] === undefined)
                throw new PropertyError(path, "duration with units");
            const scale = units[match[2]];
            if (scale === undefined)
                throw new PropertyError(path, "duration with units");
            const [n, d] = decimal(match[1]);
            if ((n * scale) % d !== 0n)
                throw new PropertyError(path, "whole nanoseconds");
            numerator = numerator * d + n * scale * denominator;
            denominator *= d;
            text = text.slice(match[0].length);
        }
        numerator *= sign;
    }
    else
        throw new PropertyError(path, "duration string or numeric milliseconds");
    if (numerator % denominator !== 0n)
        throw new PropertyError(path, "whole nanoseconds");
    const result = numerator / denominator;
    if (result < -(1n << 63n) || result >= 1n << 63n)
        throw new PropertyError(path, "signed 64-bit duration");
    return result;
}
/** Typed view of an array element; there is no raw value accessor. */
export class PropertyValue {
    path;
    #value;
    constructor(value, path = "") {
        this.path = path;
        this.#value = cloneProperty(value);
    }
    isNull() {
        return this.#value === null;
    }
    string() {
        if (typeof this.#value !== "string")
            throw new PropertyError(this.path, "string");
        return this.#value;
    }
    bool() {
        if (typeof this.#value !== "boolean")
            throw new PropertyError(this.path, "boolean");
        return this.#value;
    }
    float64() {
        const value = typeof this.#value === "bigint" ? Number(this.#value) : this.#value;
        if (typeof value !== "number" || !Number.isFinite(value))
            throw new PropertyError(this.path, "finite number");
        return value;
    }
    float32() {
        const value = Math.fround(this.float64());
        if (!Number.isFinite(value))
            throw new PropertyError(this.path, "finite float32");
        return value;
    }
    integer(bits, unsigned) {
        let value;
        if (typeof this.#value === "bigint")
            value = this.#value;
        else if (typeof this.#value === "number" && Number.isSafeInteger(this.#value))
            value = BigInt(this.#value);
        else
            throw new PropertyError(this.path, "integer without precision loss");
        const lower = unsigned ? 0n : -(1n << BigInt(bits - 1));
        const upper = (1n << BigInt(unsigned ? bits : bits - 1)) - 1n;
        if (value < lower || value > upper)
            throw new PropertyError(this.path, `${unsigned ? "u" : ""}int${String(bits)}`);
        return value;
    }
    int() {
        const value = this.int64();
        const n = Number(value);
        if (!Number.isSafeInteger(n))
            throw new PropertyError(this.path, "safe integer");
        return n;
    }
    uint() {
        const value = this.uint64();
        const n = Number(value);
        if (!Number.isSafeInteger(n))
            throw new PropertyError(this.path, "safe unsigned integer");
        return n;
    }
    int8() {
        return Number(this.integer(8, false));
    }
    int16() {
        return Number(this.integer(16, false));
    }
    int32() {
        return Number(this.integer(32, false));
    }
    int64() {
        return this.integer(64, false);
    }
    uint8() {
        return Number(this.integer(8, true));
    }
    uint16() {
        return Number(this.integer(16, true));
    }
    uint32() {
        return Number(this.integer(32, true));
    }
    uint64() {
        return this.integer(64, true);
    }
    duration() {
        return duration(this.#value, this.path);
    }
    object() {
        if (this.#value === null || typeof this.#value !== "object" || Array.isArray(this.#value))
            throw new PropertyError(this.path, "object");
        return new Properties(this.#value, this.path);
    }
    array() {
        if (!Array.isArray(this.#value))
            throw new PropertyError(this.path, "array");
        return Object.freeze(this.#value.map((value, index) => new PropertyValue(value, `${this.path}[${String(index)}]`)));
    }
}
/** Immutable configuration properties. Arbitrary names and nested values remain
 * supported. Without a fallback, missing keys return undefined; wrong types throw PropertyError.
 * Duration returns bigint nanoseconds; numeric input means milliseconds.
 */
export class Properties {
    path;
    /** Lossless wire encoding; no untyped value accessor is exposed. */
    serialize() {
        return stringify(this.#values);
    }
    static deserialize(encoded) {
        const value = normalizePropertyNumbers(parse(encoded, { intAsBigInt: true }));
        if (value === null || typeof value !== "object" || Array.isArray(value))
            throw new PropertyError("", "property mapping");
        return new Properties(value);
    }
    #values;
    constructor(values = {}, path = "") {
        this.path = path;
        this.#values = cloneProperty(values);
    }
    keys() {
        return Object.keys(this.#values).sort();
    }
    has(name) {
        return Object.hasOwn(this.#values, name);
    }
    isNull(name) {
        return this.has(name) && this.#values[name] === null;
    }
    value(name) {
        return this.has(name)
            ? new PropertyValue(this.#values[name], this.path ? `${this.path}.${name}` : name)
            : undefined;
    }
    string(name, defaultValue) {
        const value = this.value(name);
        return value === undefined ? defaultValue : value.string();
    }
    bool(name, defaultValue) {
        const value = this.value(name);
        return value === undefined ? defaultValue : value.bool();
    }
    int(name, defaultValue) {
        const value = this.value(name);
        return value === undefined ? defaultValue : value.int();
    }
    uint(name) {
        return this.value(name)?.uint();
    }
    int8(name) {
        return this.value(name)?.int8();
    }
    int16(name) {
        return this.value(name)?.int16();
    }
    int32(name) {
        return this.value(name)?.int32();
    }
    int64(name) {
        return this.value(name)?.int64();
    }
    uint8(name) {
        return this.value(name)?.uint8();
    }
    uint16(name) {
        return this.value(name)?.uint16();
    }
    uint32(name) {
        return this.value(name)?.uint32();
    }
    uint64(name) {
        return this.value(name)?.uint64();
    }
    float32(name) {
        return this.value(name)?.float32();
    }
    float64(name) {
        return this.value(name)?.float64();
    }
    duration(name, defaultValue) {
        const value = this.value(name);
        return value === undefined ? defaultValue : value.duration();
    }
    object(name) {
        return this.value(name)?.object();
    }
    array(name) {
        return this.value(name)?.array();
    }
}
function cloneProperty(value) {
    if (Array.isArray(value))
        return value.map(cloneProperty);
    if (value !== null && typeof value === "object")
        return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, cloneProperty(item)]));
    return value;
}
function normalizePropertyNumbers(value) {
    if (typeof value === "bigint") {
        const number = Number(value);
        return Number.isSafeInteger(number) ? number : value;
    }
    if (Array.isArray(value))
        return value.map(normalizePropertyNumbers);
    if (value !== null && typeof value === "object")
        return Object.fromEntries(Object.entries(value).map(([key, item]) => [
            key,
            normalizePropertyNumbers(item)
        ]));
    return value;
}
//# sourceMappingURL=properties.js.map