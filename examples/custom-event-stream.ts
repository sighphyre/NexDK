import { EventEmitter } from "events";
import { FeatureDelta, DeltaEventStream, StreamingDriver, DataSink, ApiClientFeatures, DataSource, Engine, FanOutDataSink } from "../src";

// A simple in-memory implementation of a DeltaEventStream for demonstration purposes
// This could absolutely be replaced with a real event stream, e.g., using Kafka, Debezium or WebSockets. Pick your poison
class InMemoryDeltaStream implements DeltaEventStream {
    private emitter = new EventEmitter();

    subscribe(
        onDelta: (delta: FeatureDelta) => void,
        onError?: (err: unknown) => void,
        onEnd?: () => void,
    ): () => void {
        this.emitter.on("delta", onDelta);
        if (onError) this.emitter.on("error", onError);
        if (onEnd) this.emitter.on("end", onEnd);

        return () => {
            this.emitter.off("delta", onDelta);
            if (onError) this.emitter.off("error", onError);
            if (onEnd) this.emitter.off("end", onEnd);
        };
    }

    emit(delta: FeatureDelta) {
        this.emitter.emit("delta", delta);
    }

    fail(err: unknown) {
        this.emitter.emit("error", err);
    }

    end() {
        this.emitter.emit("end");
    }
}

class DemoDataSource implements DataSource {
    private version = 0;

    async pull(accept: (snapshot: ApiClientFeatures) => Promise<void>): Promise<"success"> {
        this.version += 1;
        const snapshot: ApiClientFeatures = {
            features: [{
                name: "test",
                enabled: this.version % 2 === 0,
            }],
            segments: [
                {
                    id: 7,
                    constraints: [],
                }
            ],
            version: this.version,
        };
        await accept(snapshot);
        return "success";
    }
}

async function main() {
    const initialDataSource = new DemoDataSource();
    const eventStream = new InMemoryDeltaStream();
    const engine = new Engine();

    const streamingDriver = new StreamingDriver(initialDataSource, eventStream, engine);

    await streamingDriver.start();

    setInterval(() => {
        const isEnabled = engine.isEnabled("test-feature", { userId: "user123" });
        console.log(`Feature 'test-feature' enabled for user123: ${isEnabled}`);
    }, 1000);

    setInterval(() => {
        const enabled = Math.random() > 0.5;
        console.log("Sending a new event: feature 'test-feature' enabled =", enabled);
        eventStream.emit({ events: [{ type: "feature-updated", eventId: Date.now(), feature: { name: "test-feature", enabled } }] });
    }, 3000);
}


main().catch(err => {
    console.error("Example failed:", err);
    process.exit(1);
});
