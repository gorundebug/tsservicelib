import type { StreamConfig, TransformationType } from "./config/types.js";

/** A callable SubStream or Transaction returned by an accessor of the generated service. */
export interface SubStreamEntry {
  config(): StreamConfig;
}

/** The stream whose function a maker builds. */
export interface SubStreamCaller {
  readonly id: number;
  readonly name: string;
}

/** Entries that business code may call. */
function isEntry(type: TransformationType | undefined): boolean {
  return type === "SubStream" || type === "Transaction";
}

interface SubStreamCall {
  readonly caller: SubStreamCaller;
  readonly entry: SubStreamCaller;
}

/** Collects the calls declared by the makers of one graph. */
export class SubStreamCalls {
  readonly #calls: SubStreamCall[] = [];
  readonly #failures: string[] = [];
  #finished = false;

  public register(caller: SubStreamCaller | undefined, entry: SubStreamEntry | undefined): void {
    if (this.#finished) {
      throw new Error("SubStream call registered after the graph was built");
    }
    if (caller === undefined) {
      this.#failures.push(
        "registerSubStreamCall needs the environment passed to a function maker: the service environment has no calling stream"
      );
      return;
    }
    if (entry === undefined) {
      this.#failures.push(`stream "${caller.name}" registers a call without a SubStream`);
      return;
    }
    const { id, name } = entry.config();
    if (this.#calls.some((call) => call.caller.id === caller.id && call.entry.id === id)) {
      this.#failures.push(
        `stream "${caller.name}" registers the call of SubStream "${name}" twice`
      );
      return;
    }
    this.#calls.push({ caller: { id: caller.id, name: caller.name }, entry: { id, name } });
  }

  /** Close the registration and reject calls the graph cannot contain. */
  public finish(configs: readonly StreamConfig[], registered: ReadonlySet<number>): void {
    this.#finished = true;
    const streams = new Map(
      configs.filter(({ id }) => registered.has(id)).map((config) => [config.id, config])
    );
    const failures = [...this.#failures];
    for (const { caller, entry } of this.#calls) {
      if (!streams.has(caller.id)) {
        failures.push(
          `stream "${caller.name}" that calls SubStream "${entry.name}" is not in the graph`
        );
      }
      if (!isEntry(streams.get(entry.id)?.type)) {
        failures.push(
          `stream "${caller.name}" calls "${entry.name}", which is not a SubStream or a Transaction of this graph`
        );
      }
    }
    if (failures.length === 0) {
      const cycle = this.#cycle(streams);
      if (cycle !== undefined) {
        failures.push(`SubStream calls form a cycle: ${cycle.join(" -> ")}`);
      }
    }
    if (failures.length !== 0) {
      throw new Error(`invalid SubStream calls: ${failures.join("; ")}`);
    }
  }

  /** Entries called by one stream, for the exported graph. */
  public entriesOf(caller: number): readonly number[] {
    return this.#calls.filter((call) => call.caller.id === caller).map((call) => call.entry.id);
  }

  #cycle(streams: ReadonlyMap<number, StreamConfig>): string[] | undefined {
    const consumers = new Map<number, number[]>();
    for (const config of streams.values()) {
      for (const source of [config.idSource, ...config.idSources]) {
        // The error output of a stream has the negated ID of that stream.
        const from = Math.abs(source);
        consumers.set(from, [...(consumers.get(from) ?? []), config.id]);
      }
    }
    // The body of an entry ends at another entry or an Input: the link that
    // returns the result to the entry is not a call.
    const called = (entry: number): SubStreamCaller[] => {
      // The endpoint function of a Transaction runs as part of its call.
      const result = this.#calls
        .filter((call) => call.caller.id === entry)
        .map((call) => call.entry);
      const visited = new Set<number>();
      const pending = [...(consumers.get(entry) ?? [])];
      for (let id = pending.pop(); id !== undefined; id = pending.pop()) {
        const type = streams.get(id)?.type;
        if (visited.has(id)) continue;
        visited.add(id);
        if (isEntry(type) || type === "Input") continue;
        for (const call of this.#calls) if (call.caller.id === id) result.push(call.entry);
        pending.push(...(consumers.get(id) ?? []));
      }
      return result;
    };
    const done = new Set<number>();
    const visit = (
      entry: SubStreamCaller,
      active: readonly SubStreamCaller[]
    ): string[] | undefined => {
      const start = active.findIndex(({ id }) => id === entry.id);
      if (start >= 0) return [...active.slice(start), entry].map(({ name }) => name);
      if (done.has(entry.id)) return undefined;
      for (const next of called(entry.id)) {
        const cycle = visit(next, [...active, entry]);
        if (cycle !== undefined) return cycle;
      }
      done.add(entry.id);
      return undefined;
    };
    for (const { entry } of this.#calls) {
      const cycle = visit(entry, []);
      if (cycle !== undefined) return cycle;
    }
    return undefined;
  }
}
