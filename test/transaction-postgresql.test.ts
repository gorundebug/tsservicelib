/** Transactions on a real PostgreSQL: make test-postgresql. */
import assert from "node:assert/strict";
import type { Duplex } from "node:stream";
import { test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { sql, type CompiledQuery, type Kysely, type QueryResult } from "kysely";

import type { StreamContext } from "@gorundebug/tsservicelib/dataquery";
import {
  Connector,
  makeExecuteEndpointConsumer,
  makeExecuteStatement,
  makeRowsEndpointConsumer,
  makeRowsStatement,
  makeTransactionEndpoint,
  type TransactionOptions
} from "@gorundebug/tsservicelib/dataquery/postgresqlkysely";
import { Properties } from "@gorundebug/tsservicelib/runtime/config";
import {
  Context,
  ContextDeadlineExceededError,
  MessageContext,
  TransactionAborted,
  TransactionCollectorFunc,
  TransactionCommitFailed,
  TransactionConflict,
  TransactionDecision,
  TransactionNotStarted,
  TransactionOutcomeUnknown,
  type Completion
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
const dsn = process.env["SA_QUERY_TEST_POSTGRES_DSN"] ?? "";
const real = { skip: dsn === "" && "requires disposable PostgreSQL" };

type Row = Record<string, unknown>;

class Execute extends QueryHandler {
  public constructor(private readonly text: string) {
    super();
  }

  public buildQuery(
    _context: MessageContext,
    _sc: unknown,
    _state: undefined,
    value: number,
    db: Kysely<unknown>
  ): CompiledQuery<Row> {
    const parts = this.text.split("$value");
    const [first = "", second] = parts;
    const query =
      second === undefined
        ? sql<Row>`${sql.raw(first)}`
        : sql<Row>`${sql.raw(first)}${value}${sql.raw(second)}`;
    return query.compile(db);
  }

  public handleResult(
    context: MessageContext,
    sc: StreamContext<number, number, Error>,
    _state: undefined,
    result: QueryResult<Row>
  ): Completion {
    return sc.collect(context, Number(result.numAffectedRows ?? 0));
  }

  public handleRow(
    context: MessageContext,
    sc: StreamContext<number, number, Error>,
    _state: undefined,
    row: Row
  ): Completion {
    return sc.collect(context, Object.values(row)[0] as number);
  }
}

const insert = "INSERT INTO items VALUES ($value)";

function connector(id: number, connectionsCount: number, operationTimeoutMs = 0) {
  return new Connector<unknown>({
    id,
    name: "database",
    type: 13,
    implementation: "node/kysely",
    connectionString: dsn,
    connectionsCount,
    connectTimeoutMs: 0,
    operationTimeoutMs,
    properties: new Properties()
  });
}

class Database {
  public readonly handlers = new Map<string, Endpoint<TransactionOptions>>();

  public constructor(
    public readonly used: Connector<unknown>,
    private readonly admin: Connector<unknown>
  ) {}

  public async read(text = "SELECT value FROM items ORDER BY value"): Promise<unknown[]> {
    const { rows } = await sql.raw<Row>(text).execute(this.admin.db);
    return rows.map((row) => Object.values(row)[0]);
  }

  public execute(text = insert, then?: Then, handler: Execute = new Execute(text)): Sink {
    const sink = new Sink("Write", then);
    makeExecuteStatement(sink.stream, handler);
    return sink;
  }

  public rows(text: string, then?: Then): Sink {
    const sink = new Sink("Read", then);
    makeRowsStatement(sink.stream, new Execute(text), 2);
    return sink;
  }

  public many(
    definitions: readonly Definition[],
    handler?: Endpoint<TransactionOptions>
  ): readonly Entry[] {
    return makeTransactions(definitions, (entry, name) => {
      const used = handler ?? new Endpoint<TransactionOptions>();
      this.handlers.set(name, used);
      makeTransactionEndpoint(entry, this.used, used);
    }).entries;
  }

  public one(
    body: Body,
    options: NonNullable<Definition["options"]> = {},
    handler?: Endpoint<TransactionOptions>
  ): Entry {
    const [entry] = this.many([{ name: "Save", body, options }], handler);
    assert.ok(entry);
    return entry;
  }

  public ended(name = "Save"): unknown {
    return this.handlers.get(name)?.ended;
  }

  public checkedOut(): number {
    return this.used.pool.totalCount - this.used.pool.idleCount;
  }

  public async checkClean(): Promise<void> {
    assert.equal(this.checkedOut(), 0, "a connection was not returned");
    for (let attempt = 0; attempt < 50; attempt += 1) {
      const open = await this.read(
        "SELECT pid FROM pg_stat_activity WHERE state LIKE 'idle in transaction%' " +
          "OR (state = 'active' AND pid <> pg_backend_pid() AND backend_type = 'client backend')"
      );
      if (open.length === 0) return;
      await sleep(50);
    }
    assert.fail("a transaction was left open");
  }
}

async function scenario(
  name: string,
  run: (db: Database) => Promise<void>,
  size = 1,
  timeout = 0
): Promise<void> {
  await test(name, { ...real, timeout: 30_000 }, async () => {
    const used = connector(1, size, timeout);
    const admin = connector(2, 2);
    const db = new Database(used, admin);
    try {
      await db.read("DROP TABLE IF EXISTS items");
      await db.read("CREATE TABLE items (value int PRIMARY KEY)");
      await run(db);
      await db.checkClean();
    } finally {
      await used.stop(Context.background());
      await admin.stop(Context.background());
    }
  });
}

function call(entry: Entry | undefined, collector = decide(Commit).collector, value = 0) {
  assert.ok(entry);
  return entry.consume(new MessageContext(), value, collector);
}

for (const decision of [Commit, Rollback]) {
  await scenario(`decision ${decision}`, async (db) => {
    const write = db.execute();
    const save = db.one(async (context, value, out) => {
      await write.run(context, 1);
      await write.run(context, 2);
      assert.deepEqual(await db.read(), []);
      await out(context, value);
    });
    await call(save, decide(decision).collector);
    assert.deepEqual(await db.read(), decision === Commit ? [1, 2] : []);
    assert.deepEqual([write.values, write.errors], [[1, 1], []]);
    assert.deepEqual(db.ended(), [[decision === Commit ? "committed" : "rolled_back", undefined]]);
  });
}

await scenario("a failed statement forbids the commit", async (db) => {
  const write = db.execute();
  const save = db.one(async (context, value, out) => {
    for (const number of [1, 1, 2]) await write.run(context, number);
    await out(context, value);
  });
  await assert.rejects(
    call(save),
    (error: Error) => error instanceof TransactionAborted && error.message.includes("duplicate key")
  );
  assert.deepEqual([await db.read(), write.errors.length], [[], 2]);
  assert.deepEqual(db.ended(), [["failed", "TransactionAborted"]]);
});

await scenario("an application error leaves the transaction usable", async (db) => {
  class Refusing extends Execute {
    public override handleResult(): never {
      throw new Error("application");
    }
  }
  const refused = db.execute(insert, undefined, new Refusing(insert));
  const write = db.execute();
  const save = db.one(async (context, value, out) => {
    await refused.run(context, 1);
    await write.run(context, 2);
    await out(context, value);
  });
  await call(save);
  assert.deepEqual([await db.read(), refused.errors[0]?.message], [[1, 2], "application"]);
});

await scenario("rows are read before the next statement runs", async (db) => {
  const write = db.execute();
  const read = db.rows("SELECT * FROM generate_series(1, 5)", (context, value) =>
    write.run(context, value)
  );
  const save = db.one(async (context, value, out) => {
    await read.run(context, 0);
    await out(context, value);
  });
  await call(save);
  assert.deepEqual([await db.read(), read.errors, write.errors], [[1, 2, 3, 4, 5], [], []]);
});

await scenario("parallel branches share the connection", async (db) => {
  const write = db.execute();
  const numbers = [0, 1, 2, 3, 4, 5, 6, 7];
  const branches: Promise<void>[] = [];
  const save = db.one((context, _value, out) => {
    for (const number of numbers) {
      branches.push(write.run(context, number).then(() => out(context, number)));
    }
  });
  await call(save, decide(...numbers.slice(1).map(() => Continue), Commit).collector);
  await Promise.all(branches);
  assert.deepEqual([await db.read(), write.errors], [numbers, []]);
});

await scenario("queries of the same connector join", async (db) => {
  const execute = new Sink("Execute");
  const rows = new Sink("Rows");
  makeExecuteEndpointConsumer(execute.stream, db.used.db, new Execute(insert));
  makeRowsEndpointConsumer(rows.stream, db.used.db, new Execute("SELECT value FROM items"));
  const save = db.one(async (context, value, out) => {
    await execute.run(context, 1);
    await rows.run(context, 0);
    await out(context, value);
  });
  await call(save, decide(Rollback).collector);
  assert.deepEqual([rows.values, await db.read()], [[1], []]);
  await execute.run(new MessageContext(), 5);
  assert.deepEqual([await db.read(), execute.errors], [[5], []]);
});

for (const decision of [Commit, Rollback]) {
  await scenario(`nested ${decision}`, async (db) => {
    const write = db.execute();
    const inner: Body = async (context, value, out) => {
      await write.run(context, 2);
      await out(context, value);
    };
    let all: readonly Entry[] = [];
    all = db.many([
      { name: "Inner", body: inner },
      { name: "Strict", body: inner, options: { isolationLevel: "Serializable" } },
      {
        name: "Outer",
        body: async (context, value, out) => {
          await write.run(context, 1);
          await assert.rejects(
            all[1]?.consume(context, value, decide(Commit).collector) ?? Promise.resolve(),
            /stricter/u
          );
          await all[0]?.consume(context, value, decide(decision).collector);
          await out(context, value);
        }
      }
    ]);
    if (decision === Commit) {
      await call(all[2]);
      assert.deepEqual([await db.read(), db.ended("Inner")], [[1, 2], [["joined", undefined]]]);
    } else {
      await assert.rejects(call(all[2]), TransactionAborted);
      assert.deepEqual(await db.read(), []);
    }
  });
}

await scenario("options", async (db) => {
  const seen: unknown[] = [];
  const level = db.rows(
    "SELECT current_setting('transaction_isolation') || ' ' || current_setting('transaction_read_only')",
    (_context, value) => {
      seen.push(value);
    }
  );
  const body: Body = async (context, value, out) => {
    await level.run(context, 0);
    await out(context, value);
  };
  const stricter = new Endpoint<TransactionOptions>((context, _value, options) => {
    options.isolationLevel = "Serializable";
    return context;
  });
  await call(db.one(body));
  await call(db.one(body, { isolationLevel: "RepeatableRead", readOnly: true }));
  await call(db.one(body, {}, stricter));
  assert.deepEqual(seen, ["read committed off", "repeatable read on", "serializable off"]);
});

await scenario(
  "serializable conflict",
  async (db) => {
    const read = db.rows("SELECT count(*)::int FROM items");
    const write = db.execute();
    const both = Promise.withResolvers<undefined>();
    let waiting = 0;
    const save = db.one(
      async (context, value, out) => {
        await read.run(context, 0);
        waiting += 1;
        if (waiting === 2) both.resolve(undefined);
        await both.promise;
        await write.run(context, value);
        await out(context, value);
      },
      { isolationLevel: "Serializable" }
    );
    const results = await Promise.allSettled([call(save, undefined, 1), call(save, undefined, 2)]);
    const failed = results.flatMap((result) =>
      result.status === "rejected" ? [result.reason as Error] : []
    );
    assert.equal(failed.length, 1);
    // The server reports it from the commit, or from the write before it.
    assert.ok(
      failed[0] instanceof TransactionConflict || failed[0]?.cause instanceof TransactionConflict
    );
    assert.equal((await db.read()).length, 1);
  },
  2
);

async function onCommit(db: Database, action: string): Promise<void> {
  await db.read(
    "CREATE OR REPLACE FUNCTION at_commit() RETURNS trigger LANGUAGE plpgsql AS " +
      `$$ BEGIN ${action} RETURN NULL; END $$`
  );
  await db.read(
    "CREATE CONSTRAINT TRIGGER last AFTER INSERT ON items DEFERRABLE INITIALLY DEFERRED " +
      "FOR EACH ROW EXECUTE FUNCTION at_commit()"
  );
}

for (const [action, expected, outcome] of [
  ["RAISE EXCEPTION 'rejected';", TransactionCommitFailed, "failed"],
  ["RAISE EXCEPTION 'conflict' USING ERRCODE = '40001';", TransactionConflict, "failed"],
  [
    "PERFORM pg_terminate_backend(pg_backend_pid()); PERFORM pg_sleep(1);",
    TransactionOutcomeUnknown,
    "unknown"
  ],
  // No answer within the time of a commit.
  ["PERFORM pg_sleep(8);", TransactionOutcomeUnknown, "unknown"]
] as const) {
  await scenario(`a commit is rejected or lost: ${action.slice(0, 32)}`, async (db) => {
    await onCommit(db, action);
    const write = db.execute();
    const save = db.one(async (context, value, out) => {
      await write.run(context, value);
      await out(context, value);
    });
    await assert.rejects(
      call(save),
      (error: Error) => error instanceof expected && error.cause instanceof Error
    );
    assert.deepEqual(db.ended(), [[outcome, expected.name]]);
    assert.equal(db.checkedOut(), 0);
    if (action.includes("sleep(8)")) {
      // It was unknown indeed: the server committed after the client had left.
      await sleep(4000);
      assert.deepEqual(await db.read(), [0]);
      await db.read("DELETE FROM items");
    }
    assert.deepEqual(await db.read(), []);
    await db.read("DROP TRIGGER last ON items");
    await call(save, undefined, 9);
    assert.deepEqual(await db.read(), [9], "the pool still works");
  });
}

await scenario("a connection lost in the body and stale in the pool", async (db) => {
  const pid = db.rows("SELECT pg_backend_pid()");
  const write = db.execute();
  let kill = true;
  const terminate = () => db.read(`SELECT pg_terminate_backend(${String(pid.values.at(-1))})`);
  const save = db.one(async (context, value, out) => {
    await pid.run(context, 0);
    await write.run(context, 1);
    if (kill) {
      await terminate();
      await sleep(50); // The loss is noticed while no statement runs.
      await write.run(context, 2);
    }
    await out(context, value);
  });
  await assert.rejects(call(save), TransactionAborted);
  assert.deepEqual(await db.read(), []);
  kill = false;
  await call(save);
  await db.read("DELETE FROM items");
  // The idle connection dies in the pool; nothing has run, so BEGIN takes another one.
  await terminate();
  await call(save);
  assert.deepEqual(await db.read(), [1]);
});

await scenario("a connection lost during a statement and during a plain Query", async (db) => {
  const suicide = "SELECT pg_terminate_backend(pg_backend_pid()), pg_sleep(1)";
  const statement = db.execute(suicide);
  const save = db.one(async (context, value, out) => {
    await statement.run(context, 0);
    await out(context, value);
  });
  await assert.rejects(call(save), TransactionAborted);
  const query = new Sink("Query");
  makeExecuteEndpointConsumer(query.stream, db.used.db, new Execute(suicide));
  await query.run(new MessageContext(), 0);
  assert.equal(query.errors.length, 1);
  // The same without a word from the server. A checked out client has no
  // listener of the pool, so its error event would end the process.
  const cut = () => {
    db.used.pool.once("acquire", (client) => {
      const { stream } = (client as unknown as { connection: { stream: Duplex } }).connection;
      setTimeout(() => stream.destroy(new Error("reset")), 50);
    });
  };
  const sleeping = "SELECT pg_sleep(1)";
  const plain = new Sink("Plain");
  makeExecuteEndpointConsumer(plain.stream, db.used.db, new Execute(sleeping));
  cut();
  await plain.run(new MessageContext(), 0);
  assert.match(plain.errors[0]?.message ?? "", /reset|terminated/u);
  const step = db.execute(sleeping);
  cut();
  await assert.rejects(
    call(
      db.one(async (context, value, out) => {
        await step.run(context, 0);
        await out(context, value);
      })
    ),
    TransactionAborted
  );
});

for (const decision of [Commit, Rollback, Continue]) {
  await scenario(`a deadline between statements, ${decision}`, async (db) => {
    const write = db.execute();
    const save = db.one(
      async (context, value, out) => {
        await write.run(context, 1);
        await sleep(350);
        await out(context, value);
      },
      {},
      new Endpoint<TransactionOptions>((context) => context.bounded(300))
    );
    const running = call(save, decide(decision).collector);
    if (decision === Continue) await assert.rejects(running, ContextDeadlineExceededError);
    else await running;
    assert.deepEqual(await db.read(), decision === Commit ? [1] : []);
  });
}

await scenario("a statement is interrupted by the end of the context", async (db) => {
  const slow = db.execute("SELECT pg_sleep(20)");
  const save = db.one(
    async (context, value, out) => {
      await slow.run(context, 0);
      await out(context, value);
    },
    {},
    new Endpoint<TransactionOptions>((context) => context.bounded(200))
  );
  const started = performance.now();
  await assert.rejects(call(save), TransactionAborted);
  assert.ok(performance.now() - started < 3000);
  assert.ok(slow.errors[0] instanceof ContextDeadlineExceededError);
});

await scenario(
  "a statement is interrupted by its timeout",
  async (db) => {
    const slow = db.execute("SELECT pg_sleep(20)");
    const save = db.one(async (context, value, out) => {
      await slow.run(context, 0);
      await out(context, value);
    });
    await assert.rejects(call(save), TransactionAborted);
    assert.equal(slow.errors.length, 1);
  },
  1,
  200
);

await scenario("own SQL cannot end the transaction unnoticed", async (db) => {
  const write = db.execute();
  const end = db.execute("COMMIT");
  const save = db.one(async (context, value, out) => {
    await write.run(context, 1);
    await end.run(context, 0);
    await out(context, value);
  });
  await assert.rejects(
    call(save),
    (error: Error) =>
      error instanceof TransactionOutcomeUnknown && error.message.includes("own SQL")
  );
});

await scenario("exceptions and waiting for the pool", async (db) => {
  const write = db.execute();
  const save = db.one(async (context, value, out) => {
    await write.run(context, value);
    if (value === 1) throw new RangeError("body");
    await out(context, value);
  });
  await assert.rejects(call(save, undefined, 1), RangeError);
  await call(
    save,
    new TransactionCollectorFunc(async (context) => {
      // The only connection is busy: waiting for it ends with the deadline.
      await assert.rejects(
        save.consume(context.bounded(100), 3, decide(Commit).collector),
        (error: Error) =>
          error instanceof TransactionNotStarted &&
          error.cause instanceof ContextDeadlineExceededError
      );
      return Commit;
    }),
    2
  );
  assert.deepEqual(await db.read(), [2]);
  await sleep(20); // The late connection returns to the pool by itself.
});

await scenario("a Query waits for the pool no longer than its deadline", async (db) => {
  const consumers = [new Sink("Execute"), new Sink("Rows")] as const;
  makeExecuteEndpointConsumer(consumers[0].stream, db.used.db, new Execute("SELECT 1"));
  makeRowsEndpointConsumer(consumers[1].stream, db.used.db, new Execute("SELECT 1"));
  const busy = await db.used.pool.connect();
  try {
    for (const query of consumers) {
      const started = Date.now();
      await query.run(new MessageContext().bounded(100), 0);
      assert.ok(Date.now() - started < 2000);
      assert.ok(query.errors[0] instanceof ContextDeadlineExceededError, String(query.errors[0]));
    }
  } finally {
    busy.release();
  }
  await sleep(50); // The late connections return to the pool by themselves.
  assert.equal(db.checkedOut(), 0);
  await consumers[1].run(new MessageContext(), 0);
  assert.equal(consumers[1].values.length, 1);
});
