import type { TransactionStreamConfig } from "../runtime/config/types.js";
import { ConsumedStream } from "../runtime/consumed-stream.js";
import { type MessageContext } from "../runtime/context.js";
import type { RuntimeEnvironment } from "../runtime/environment/runtime-environment.js";
import type { StreamSerde } from "../runtime/serde/serde.js";
import type { TypedStream, TypedStreamConsumer } from "../runtime/stream.js";
import { type TransactionCollector, type TransactionEndpoint, type TransactionHandle, type TypedTransaction } from "../runtime/transaction.js";
/**
 * Delivers results as a SubStream does; the endpoint owns the native
 * transaction. No work is started here: links alone decide where the body runs.
 */
export declare class TransactionStream<T, R> extends ConsumedStream<T> implements TransactionHandle<T, R>, TypedTransaction<T> {
    #private;
    constructor(config: TransactionStreamConfig, environment: RuntimeEnvironment, serde: StreamSerde<T>);
    config(): TransactionStreamConfig;
    endpointId(): number;
    setConsumer(consumer: TypedStreamConsumer<T>): void;
    setSource(source: TypedStream<R>): void;
    setTransactionEndpoint(endpoint: TransactionEndpoint<T>): void;
    build(): void;
    consume(context: MessageContext, value: T, collector: TransactionCollector<R>): Promise<void>;
}
export declare function makeTransactionStream<T, R>(config: TransactionStreamConfig, environment: RuntimeEnvironment): TransactionStream<T, R>;
//# sourceMappingURL=transaction.d.ts.map