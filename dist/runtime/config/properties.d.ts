/** Invalid present value. Missing keys return undefined; values are never logged. */
export declare class PropertyError extends Error {
    readonly path: string;
    readonly expected: string;
    constructor(path: string, expected: string);
}
/** Typed view of an array element; there is no raw value accessor. */
export declare class PropertyValue {
    #private;
    readonly path: string;
    constructor(value: unknown, path?: string);
    isNull(): boolean;
    string(): string;
    bool(): boolean;
    float64(): number;
    float32(): number;
    private integer;
    int(): number;
    uint(): number;
    int8(): number;
    int16(): number;
    int32(): number;
    int64(): bigint;
    uint8(): number;
    uint16(): number;
    uint32(): number;
    uint64(): bigint;
    duration(): bigint;
    object(): Properties;
    array(): readonly PropertyValue[];
}
/** Immutable configuration properties. Arbitrary names and nested values remain
 * supported. Without a fallback, missing keys return undefined; wrong types throw PropertyError.
 * Duration returns bigint nanoseconds; numeric input means milliseconds.
 */
export declare class Properties {
    #private;
    private readonly path;
    /** Lossless wire encoding; no untyped value accessor is exposed. */
    serialize(): string;
    static deserialize(encoded: string): Properties;
    constructor(values?: Readonly<Record<string, unknown>>, path?: string);
    keys(): readonly string[];
    has(name: string): boolean;
    isNull(name: string): boolean;
    private value;
    /** Fallback only for a missing key; present null or invalid values still throw. */
    string(name: string): string | undefined;
    string(name: string, defaultValue: string): string;
    /** Fallback only for a missing key; present null or invalid values still throw. */
    bool(name: string): boolean | undefined;
    bool(name: string, defaultValue: boolean): boolean;
    /** Fallback only for a missing key; present null or invalid values still throw. */
    int(name: string): number | undefined;
    int(name: string, defaultValue: number): number;
    uint(name: string): number | undefined;
    int8(name: string): number | undefined;
    int16(name: string): number | undefined;
    int32(name: string): number | undefined;
    int64(name: string): bigint | undefined;
    uint8(name: string): number | undefined;
    uint16(name: string): number | undefined;
    uint32(name: string): number | undefined;
    uint64(name: string): bigint | undefined;
    float32(name: string): number | undefined;
    float64(name: string): number | undefined;
    /** Fallback only for a missing key; present null or invalid values still throw. */
    duration(name: string): bigint | undefined;
    duration(name: string, defaultValue: bigint): bigint;
    object(name: string): Properties | undefined;
    array(name: string): readonly PropertyValue[] | undefined;
}
//# sourceMappingURL=properties.d.ts.map