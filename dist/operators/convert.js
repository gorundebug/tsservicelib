import { ConsumedStream } from "../runtime/consumed-stream.js";
export class ConvertStream extends ConsumedStream {
    convert;
    constructor(config, source, convert) {
        const environment = source.runtimeEnvironment();
        super(config, environment, environment.serdeByName(config.valueType));
        this.convert = convert;
        source.setConsumer(this);
        environment.registerStream(this);
    }
    functionImplementation() { return undefined; }
    consume(context, value) {
        if (!this.tracingEnabled(context))
            return this.emit(context, this.convert(value));
        return this.traceCompletion(context, "stream.convert", (spanContext) => this.emit(spanContext, this.convert(value)));
    }
}
export function makeConvertStream(config, source, convert) {
    return new ConvertStream(config, source, convert);
}
//# sourceMappingURL=convert.js.map