/** Transactions on a store that behaves differently from PostgreSQL. */
import assert from "node:assert/strict";
import { test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";

import {
  makeEndpointConsumer,
  makeStatementConsumer,
  makeTransactionEndpoint,
  type NativeTransaction,
  type TransactionStore
} from "@gorundebug/tsservicelib/dataquery";
import { makeMapStream, makeSubStream } from "@gorundebug/tsservicelib/operators";
import { Properties, type AnyStreamConfig } from "@gorundebug/tsservicelib/runtime/config";
import {
  ContextDeadlineExceededError,
  MessageContext,
  SubStreamCollectorFunc,
  TransactionAborted,
  TransactionClosed,
  TransactionCollectorFunc,
  TransactionCommitFailed,
  TransactionConflict,
  TransactionDecision,
  TransactionNotStarted,
  TransactionOutcomeUnknown,
  TransactionRequired
} from "@gorundebug/tsservicelib/runtime";

import {
  Endpoint,
  QueryHandler,
  Sink,
  decide,
  makeTransactions,
  type Body,
  type Definition,
  type Entry,
  type Then
} from "./support/transactions.js";

const { Commit, Rollback, Continue } = TransactionDecision;

interface Options {
  level: string | undefined;
  readOnly: boolean;
}

class Native implements NativeTransaction {
  public readonly work: number[] = [];
  public readonly operationTimeoutMs: number;

  public constructor(private readonly store: Store) {
    this.operationTimeoutMs = store.operationTimeoutMs;
  }

  public async commit(): Promise<void> {
    await sleep(1);
    this.store.log.push("commit");
    this.store.open -= 1;
    if (this.store.commitError !== undefined) throw this.store.commitError;
    this.store.written.push(...this.work);
  }

  public rollback(): Promise<void> {
    this.store.log.push("rollback");
    this.store.open -= 1;
    return Promise.resolve();
  }

  public operationError(error: Error): Promise<{ error: Error; usable: boolean }> {
    return Promise.resolve({ error, usable: !this.store.failedOperationAborts });
  }
}

class Store implements TransactionStore<Native, Options> {
  public readonly written: number[] = [];
  public readonly log: string[] = [];
  public readonly begun: Options[] = [];
  public readonly identity = {};
  public open = 0;
  public commitError: Error | undefined;
  public beginError: Error | undefined;
  public failedOperationAborts = false;
  public operationTimeoutMs = 0;
  readonly #handlers = new Map<string, Endpoint<Options>>();
  #running = 0;

  public begin(_signal: AbortSignal, _name: string, options: Options): Promise<Native> {
    if (this.beginError !== undefined) return Promise.reject(this.beginError);
    this.begun.push({ ...options });
    this.open += 1;
    return Promise.resolve(new Native(this));
  }

  public checkJoin(outer: Options, inner: Options): void {
    if (inner.level === "Serializable" && outer.level !== "Serializable") {
      throw new Error("stricter");
    }
  }

  public ended(name = "Save"): [string, string | undefined][] {
    return this.#handlers.get(name)?.ended ?? [];
  }

  public bind(entry: Entry, name: string, handler = new Endpoint<Options>()): void {
    this.#handlers.set(name, handler);
    makeTransactionEndpoint(
      entry,
      this,
      (config) => ({ level: config.isolationLevel, readOnly: config.readOnly ?? false }),
      handler
    );
  }

  public one(
    body: Body,
    handler?: Endpoint<Options>,
    options: NonNullable<Definition["options"]> = {}
  ): Entry {
    const { entries } = makeTransactions([{ name: "Save", body, options }], (entry, name) => {
      this.bind(entry, name, handler);
    });
    const [entry] = entries;
    assert.ok(entry);
    return entry;
  }

  public statement(
    name = "Write",
    action?: Then,
    then?: Then,
    handler: QueryHandler = new QueryHandler()
  ): Sink {
    const sink = new Sink(name, then);
    makeStatementConsumer(sink.stream, handler, this.#run(action));
    return sink;
  }

  public query(): Sink {
    const sink = new Sink("Query");
    makeEndpointConsumer(
      sink.stream,
      new QueryHandler(),
      (_context, _sc, _state, value) => {
        this.written.push(value);
      },
      {},
      { store: this.identity, execute: this.#run() }
    );
    return sink;
  }

  #run(action?: Then) {
    return async (
      native: NativeTransaction,
      context: MessageContext,
      sc: { collect(context: MessageContext, value: number): unknown },
      _state: undefined,
      value: number
    ): Promise<void> => {
      assert.equal(this.#running, 0, "operations share one connection");
      this.#running += 1;
      try {
        await sleep(1);
        await action?.(context, value);
        (native as Native).work.push(value);
        await sc.collect(context, value);
      } finally {
        this.#running -= 1;
      }
    };
  }
}

class Failure extends Error {}

const fail = (): never => {
  throw new Failure("no");
};

for (const [decision, written, outcome] of [
  [Commit, [1, 2], "committed"],
  [Rollback, [], "rolled_back"]
] as const) {
  await test(`the decision ${decision} is executed before the call returns`, async () => {
    const store = new Store();
    const write = store.statement();
    const save = store.one(async (context, value, out) => {
      await write.run(context, 1);
      await write.run(context, 2);
      await out(context, value);
    });
    const caller = new MessageContext();
    await save.consume(
      caller,
      7,
      new TransactionCollectorFunc((context) => {
        assert.equal(context, caller, "the collector runs outside the transaction");
        assert.deepEqual(store.log, [], "the collector only decides");
        return Promise.resolve(decision);
      })
    );
    assert.deepEqual([store.written, store.open, write.errors], [written, 0, []]);
    assert.deepEqual(store.ended(), [[outcome, undefined]]);
  });
}

for (const aborts of [false, true]) {
  await test(`a failed operation leaves through the error output, aborts=${String(aborts)}`, async () => {
    const store = new Store();
    store.failedOperationAborts = aborts;
    const good = store.statement();
    const bad = store.statement("Bad", fail);
    const save = store.one(async (context, value, out) => {
      await good.run(context, 1);
      await bad.run(context, 2);
      assert.ok(bad.errors[0] instanceof Failure);
      await out(context, value);
    });
    const call = save.consume(new MessageContext(), 7, decide(Commit).collector);
    if (aborts) {
      await assert.rejects(call, (error: Error) => {
        assert.ok(error instanceof TransactionAborted && error.cause instanceof Failure);
        assert.equal(error.message, 'Transaction "Save": transaction aborted: no');
        return true;
      });
      assert.deepEqual([store.written, store.ended()], [[], [["failed", "TransactionAborted"]]]);
    } else {
      await call;
      assert.deepEqual(store.written, [1]);
    }
    assert.equal(store.open, 0);
  });
}

await test("the next operation runs inside the emission", async () => {
  const store = new Store();
  const second = store.statement("Second");
  const first = store.statement("First", undefined, (context, value) =>
    second.run(context, value + 1)
  );
  const save = store.one(async (context, value, out) => {
    await first.run(context, 1);
    await out(context, value);
  });
  await save.consume(new MessageContext(), 0, decide(Commit).collector);
  assert.deepEqual(store.written, [1, 2]);
});

for (const ending of ["deadline", "cancelled"] as const) {
  for (const decision of [Commit, Rollback, Continue]) {
    await test(`${decision} after the context has ended: ${ending}`, async () => {
      const store = new Store();
      const write = store.statement();
      const late = store.statement("Late");
      const abort = new AbortController();
      const handler = new Endpoint<Options>((context) =>
        ending === "deadline" ? context.bounded(30) : context
      );
      const save = store.one(async (context, value, out) => {
        await write.run(context, 1);
        if (ending === "cancelled") abort.abort(new Failure("cancelled"));
        await sleep(50);
        await late.run(context, 2);
        await out(context, value);
      }, handler);
      const caller = new MessageContext(abort.signal);
      const { collector, seen } = decide(decision);
      const call = save.consume(caller, 7, collector);
      const reason = ending === "deadline" ? ContextDeadlineExceededError : Failure;
      if (decision === Continue) await assert.rejects(call, reason);
      else await call;
      assert.ok(late.errors[0] instanceof reason);
      assert.deepEqual(seen, [7]);
      assert.deepEqual(store.written, decision === Commit ? [1] : []);
      assert.equal(caller.deadline(), undefined);
      assert.equal(store.open, 0);
    });
  }

  await test(`no result rolls back when the context ends: ${ending}`, async () => {
    const store = new Store();
    const save = store.one(() => undefined);
    const abort = new AbortController();
    let context = new MessageContext(abort.signal);
    if (ending === "deadline") context = context.bounded(30);
    // Holds the process: the timer of a context does not.
    const timer = setTimeout(
      () => {
        abort.abort(new Failure("cancelled"));
      },
      ending === "deadline" ? 1000 : 30
    );
    await assert.rejects(
      save.consume(context, 7, decide(Commit).collector),
      ending === "deadline" ? ContextDeadlineExceededError : Failure
    );
    clearTimeout(timer);
    assert.deepEqual([store.log, store.open], [["rollback"], 0]);
    assert.equal(store.ended()[0]?.[0], "rolled_back");
  });
}

await test("an operation is interrupted by its timeout, not the call", async () => {
  const store = new Store();
  store.operationTimeoutMs = 20;
  const slow = store.statement("Slow", (context) =>
    sleep(5000, undefined, { signal: context.signal() }).catch(() => {
      throw context.signal().reason as Error;
    })
  );
  const write = store.statement();
  const save = store.one(async (context, value, out) => {
    await slow.run(context, 1);
    await write.run(context, 2);
    await out(context, value);
  });
  await save.consume(new MessageContext(), 7, decide(Commit).collector);
  assert.ok(slow.errors[0] instanceof ContextDeadlineExceededError);
  assert.deepEqual(store.written, [2]);
});

await test("parallel branches are queued and awaited", async () => {
  const store = new Store();
  const write = store.statement();
  const branches: Promise<void>[] = [];
  const numbers = [0, 1, 2, 3, 4, 5, 6, 7];
  const save = store.one((context, _value, out) => {
    for (const number of numbers) {
      branches.push(write.run(context, number).then(() => out(context, number)));
    }
  });
  const { collector, seen } = decide(...numbers.slice(1).map(() => Continue), Commit);
  await save.consume(new MessageContext(), 0, collector);
  await Promise.all(branches);
  assert.deepEqual([store.written, seen], [numbers, numbers]);
});

await test("results after the decision are dropped and callbacks do not overlap", async () => {
  const store = new Store();
  const branches: Promise<void>[] = [];
  let running = 0;
  const seen: number[] = [];
  const save = store.one((context, _value, out) => {
    for (const number of [1, 2, 3]) branches.push(Promise.resolve(out(context, number)));
  });
  await save.consume(
    new MessageContext(),
    0,
    new TransactionCollectorFunc<number>(async (_context, value) => {
      running += 1;
      assert.equal(running, 1);
      await sleep(5);
      running -= 1;
      seen.push(value);
      return value === 2 ? Commit : Continue;
    })
  );
  await Promise.all(branches);
  assert.deepEqual(seen, [1, 2]);
});

await test("late operations are refused", async () => {
  const store = new Store();
  const write = store.statement();
  const query = store.query();
  const release = Promise.withResolvers<undefined>();
  const late: Promise<void>[] = [];
  const save = store.one(async (context, value, out) => {
    late.push(
      release.promise.then(async () => {
        await write.run(context, 1);
        await query.run(context, 2);
        await out(context, 99);
      })
    );
    await out(context, value);
  });
  const { collector, seen } = decide(Commit);
  await save.consume(new MessageContext(), 7, collector);
  release.resolve(undefined);
  await Promise.all(late);
  assert.ok(write.errors[0] instanceof TransactionClosed);
  assert.ok(query.errors[0] instanceof TransactionClosed);
  assert.deepEqual([store.written, seen], [[], [7]]);
});

await test("a Statement follows the invocation through a SubStream", async () => {
  const store = new Store();
  const write = store.statement("Insert");
  const query = store.query();
  const common = {
    properties: new Properties(),
    pipeline: "main",
    idService: 1,
    idSources: [],
    xPos: 0,
    yPos: 0,
    valueType: "int32"
  };
  const entryConfig = {
    ...common,
    id: 11,
    name: "Nested",
    type: "SubStream",
    idSource: 12
  } as const;
  const stepConfig = { ...common, id: 12, name: "Step", type: "Map", idSource: 11 } as const;
  const extra: AnyStreamConfig[] = [entryConfig, stepConfig];
  let nested: (context: MessageContext) => Promise<void> = () => Promise.resolve();
  const { environment, entries } = makeTransactions(
    [
      {
        name: "Save",
        body: async (context, value, out) => {
          await nested(context);
          await query.run(context, 2);
          await out(context, value);
        }
      }
    ],
    (entry, name) => {
      store.bind(entry, name);
    },
    extra
  );
  const entry = makeSubStream<number, number>(entryConfig, environment);
  entry.setSource(
    makeMapStream<number, number>(stepConfig, entry, {
      map: async (context, _stream, value, out) => {
        await write.run(context, value);
        await out.out(context, value);
      }
    })
  );
  nested = (context) => entry.consume(context, 1, new SubStreamCollectorFunc(() => true));
  const [save] = entries;
  assert.ok(save);
  await save.consume(new MessageContext(), 7, decide(Rollback).collector);
  assert.deepEqual(store.written, []);
  await save.consume(new MessageContext(), 7, decide(Commit).collector);
  assert.deepEqual(store.written, [1, 2]);
  await nested(new MessageContext());
  assert.ok(write.errors[0] instanceof TransactionRequired);
  assert.match(write.errors[0].message, /"Insert"/u);
  await query.run(new MessageContext(), 3);
  assert.deepEqual(store.written, [1, 2, 3]);
});

for (const decision of [Commit, Rollback]) {
  await test(`a nested call joins: ${decision}`, async () => {
    const store = new Store();
    const write = store.statement();
    let all: readonly Entry[] = [];
    const { entries } = makeTransactions(
      [
        {
          name: "Inner",
          body: async (context, value, out) => {
            await write.run(context, 2);
            await out(context, value);
          }
        },
        {
          name: "Outer",
          body: async (context, value, out) => {
            await write.run(context, 1);
            await all[0]?.consume(context, value, decide(decision).collector);
            assert.deepEqual(store.log, []);
            await write.run(context, 3);
            await out(context, value);
          }
        }
      ],
      (entry, name) => {
        store.bind(entry, name);
      }
    );
    all = entries;
    const call = all[1]?.consume(new MessageContext(), 7, decide(Commit).collector);
    assert.ok(call);
    if (decision === Commit) {
      await call;
      assert.deepEqual(store.written, [1, 2, 3]);
      assert.deepEqual(store.ended("Inner"), [["joined", undefined]]);
    } else {
      await assert.rejects(call, /"Inner" was rolled back/u);
      assert.deepEqual([store.written, store.ended("Inner")], [[], [["rolled_back", undefined]]]);
    }
    assert.equal(store.begun.length, 1);
  });
}

await test("a stricter nested call is refused and another store is separate", async () => {
  const store = new Store();
  const other = new Store();
  const write = store.statement();
  const otherWrite = other.statement();
  const inner: Body = async (context, value, out) => {
    await otherWrite.run(context, 1);
    await out(context, value);
  };
  let all: readonly Entry[] = [];
  const { entries } = makeTransactions(
    [
      { name: "Strict", body: inner, options: { isolationLevel: "Serializable" } },
      { name: "Separate", body: inner },
      {
        name: "Outer",
        body: async (context, value, out) => {
          await assert.rejects(
            all[0]?.consume(context, value, decide(Commit).collector) ?? Promise.resolve(),
            (error: Error) =>
              error instanceof TransactionNotStarted && error.message.includes("stricter")
          );
          await all[1]?.consume(context, value, decide(Commit).collector);
          assert.deepEqual(other.written, [1]);
          await write.run(context, 2);
          await out(context, value);
        }
      }
    ],
    (entry, name) => {
      (name === "Separate" ? other : store).bind(entry, name);
    }
  );
  all = entries;
  await all[2]?.consume(new MessageContext(), 7, decide(Rollback).collector);
  assert.deepEqual([store.written, other.written, store.open, other.open], [[], [1], 0, 0]);
});

for (const [raised, expected, outcome] of [
  [new TransactionConflict("Save"), TransactionConflict, "failed"],
  [new TransactionCommitFailed("Save"), TransactionCommitFailed, "failed"],
  [new TransactionOutcomeUnknown("Save"), TransactionOutcomeUnknown, "unknown"],
  [new Failure("link"), TransactionOutcomeUnknown, "unknown"]
] as const) {
  await test(`commit error ${raised.constructor.name}`, async () => {
    const store = new Store();
    store.commitError = raised;
    const save = store.one((context, value, out) => out(context, value));
    await assert.rejects(
      save.consume(new MessageContext(), 7, decide(Commit).collector),
      (error: Error) => {
        assert.ok(error instanceof expected);
        assert.match(error.message, /"Save"/u);
        if (raised instanceof Failure) assert.equal(error.cause, raised);
        return true;
      }
    );
    assert.deepEqual(store.ended(), [[outcome, expected.name]]);
  });
}

for (const reason of ["refused", "store", "disabled"] as const) {
  await test(`not started: ${reason}`, async () => {
    const store = new Store();
    if (reason === "store") store.beginError = new Failure("no connection");
    const save = store.one(
      () => {
        throw new Error("must not run");
      },
      new Endpoint<Options>((context) => (reason === "refused" ? fail() : context)),
      { enabled: reason !== "disabled" }
    );
    await assert.rejects(
      save.consume(new MessageContext(), 7, decide(Commit).collector),
      TransactionNotStarted
    );
    assert.equal(store.open, 0);
    assert.equal(store.ended().length, reason === "store" ? 1 : 0);
  });
}

for (const where of ["body", "behind a statement", "collector"] as const) {
  await test(`an exception rolls back and continues: ${where}`, async () => {
    const store = new Store();
    const handler = new QueryHandler();
    const write = store.statement(
      "Write",
      undefined,
      where === "behind a statement" ? fail : undefined,
      handler
    );
    const save = store.one(async (context, value, out) => {
      await write.run(context, 1);
      if (where === "body") fail();
      await out(context, value);
    });
    await assert.rejects(
      save.consume(new MessageContext(), 7, new TransactionCollectorFunc(fail)),
      Failure
    );
    assert.deepEqual([store.written, store.open], [[], 0]);
    assert.deepEqual(store.ended(), [["rolled_back", "Error"]]);
    assert.deepEqual(write.errors, [], "the graph behind an operation did not fail the operation");
    assert.equal(handler.ended.length, 1);
  });
}

await test("an operation cannot wait for its own connection", async () => {
  const store = new Store();
  const other = store.statement("Other");
  const write = store.statement("Write", (context, value) => other.run(context, value));
  const save = store.one(async (context, value, out) => {
    await write.run(context, 1);
    await out(context, value);
  });
  await save.consume(new MessageContext(), 7, decide(Rollback).collector);
  assert.match(other.errors[0]?.message ?? "", /before it has finished/u);
});

await test("a context replaced by a function of an operation does not lose the transaction", async () => {
  class Detached extends QueryHandler {
    public override beginRequest() {
      return { context: new MessageContext(), state: undefined };
    }
  }
  const store = new Store();
  const write = store.statement("Write", undefined, undefined, new Detached());
  const save = store.one(async (context, value, out) => {
    await write.run(context, 1);
    await out(context, value);
  });
  await save.consume(new MessageContext(), 7, decide(Rollback).collector);
  assert.deepEqual([write.errors, write.values, store.written], [[], [1], []]);
});

await test("a failed endRequest keeps the original error as its cause", async () => {
  class Broken extends Endpoint<Options> {
    public override endRequest(): void {
      throw new Error("end");
    }
  }
  const store = new Store();
  const save = store.one(fail, new Broken());
  await assert.rejects(
    save.consume(new MessageContext(), 7, decide(Commit).collector),
    (error: Error) => error.message === "end" && error.cause instanceof Failure
  );
  assert.equal(store.open, 0);
});

await test("a Workflow cannot open a transaction", async () => {
  const store = new Store();
  const { environment, entries } = makeTransactions(
    [{ name: "Save", body: fail }],
    (entry, name) => {
      store.bind(entry, name);
    }
  );
  Object.defineProperty(environment, "isDurableWorkflow", { value: true });
  await assert.rejects(
    entries[0]?.consume(new MessageContext(), 7, decide(Commit).collector) ?? Promise.resolve(),
    (error: Error) => error instanceof TransactionNotStarted && error.message.includes("Activity")
  );
  assert.deepEqual(store.begun, []);
});

await test("an incomplete Transaction is not built", () => {
  assert.throws(
    () => makeTransactions([{ name: "Save", body: fail }], () => undefined),
    /an endpoint/u
  );
});
