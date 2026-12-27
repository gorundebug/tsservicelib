import type { StatementStreamConfig } from "../runtime/config/types.js";
import { ConsumedStream } from "../runtime/consumed-stream.js";
import type { MessageContext } from "../runtime/context.js";
import type { StreamSerde } from "../runtime/serde/serde.js";
import type { Completion, Consumer, TypedStream, TypedStreamConsumer } from "../runtime/stream.js";
import { ErrorStream } from "./error.js";
import type { TypedQueryStream } from "./query.js";
/** A Query without an endpoint: the transaction of the invocation selects the store. */
export declare class StatementStream<T, R, E> extends ConsumedStream<R> implements TypedQueryStream<T, R, E>, TypedStreamConsumer<T> {
    #private;
    constructor(config: StatementStreamConfig, source: TypedStream<T>);
    endpointId(): undefined;
    errorStream(): ErrorStream<E>;
    setQueryConsumer(consumer: Consumer<T>): void;
    inputSerde(): StreamSerde<T>;
    consume(context: MessageContext, value: T): Completion;
    consumeResult(context: MessageContext, value: R): Completion;
}
export declare function makeStatementStream<T, R, E>(config: StatementStreamConfig, source: TypedStream<T>): StatementStream<T, R, E>;
//# sourceMappingURL=statement.d.ts.map