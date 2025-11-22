import { EventEmitter } from "events";
import { DataSink, DataSource, Snapshot } from "../src/hydration/hydration-components";
import { FeatureDelta, DeltaEventStream, StreamingDriver } from "../src";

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

class LoggingSink implements DataSink {
    async push(snapshot: Snapshot): Promise<void> {
        console.log("Received snapshot:", JSON.stringify(snapshot, null, 2));
    }
}

class DemoDataSource implements DataSource {
    private version = 0;

    async pull(push: (snapshot: Snapshot) => Promise<void>): Promise<"success"> {
        this.version += 1;
        const snapshot: Snapshot = {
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
        await push(snapshot);
        return "success";
    }
}

async function main() {
    const initialDataSource = new DemoDataSource();
    const eventStream = new InMemoryDeltaStream();
    const loggingSink = new LoggingSink();

    const streamingDriver = new StreamingDriver(initialDataSource, eventStream, loggingSink);

    await streamingDriver.start();

    eventStream.emit({ events: [{ type: "feature-updated", eventId: 1, feature: { name: "Feature 1", enabled: true } }] });
    eventStream.emit({ events: [{ type: "feature-removed", eventId: 3, project: "default", featureName: "test" }] });
}


main().catch(err => {
    console.error("Example failed:", err);
    process.exit(1);
});
