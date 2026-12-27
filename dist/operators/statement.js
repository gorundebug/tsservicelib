import { ConsumedStream } from "../runtime/consumed-stream.js";
import { ErrorStream } from "./error.js";
/** A Query without an endpoint: the transaction of the invocation selects the store. */
export class StatementStream extends ConsumedStream {
    #errorStream;
    #inputSerde;
    #queryConsumer;
    constructor(config, source) {
        const environment = source.runtimeEnvironment();
        super(config, environment, environment.serdeByName(config.valueType));
        this.#inputSerde = source.serde();
        this.#errorStream = new ErrorStream(config, environment, environment.streamErrorSerde(config.id), this);
        source.setConsumer(this);
        environment.registerStream(this);
    }
    endpointId() {
        return undefined;
    }
    errorStream() {
        return this.#errorStream;
    }
    setQueryConsumer(consumer) {
        this.#queryConsumer = consumer;
    }
    inputSerde() {
        return this.#inputSerde;
    }
    consume(context, value) {
        const consumer = this.#queryConsumer;
        if (consumer === undefined)
            return;
        return this.traceCompletion(context, "stream.statement", (spanContext) => consumer.consume(spanContext, value));
    }
    consumeResult(context, value) {
        return this.emit(context, value);
    }
}
export function makeStatementStream(config, source) {
    return new StatementStream(config, source);
}
//# sourceMappingURL=statement.js.map