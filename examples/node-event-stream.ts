import { EventEmitter } from "events";
import { DataSink, DataSource, Snapshot } from "../src/hydration/hydration-components";
import { Delta, DeltaEventStream, StreamingDriver } from "../src";

class InMemoryDeltaStream implements DeltaEventStream {
    private emitter = new EventEmitter();

    subscribe(
        onDelta: (delta: Delta) => void,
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

    emit(delta: Delta) {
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
            features: { featureA: this.version % 2 === 0 },
            segments: { segmentX: [`user${this.version}`] },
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

    const deltaDriver = new StreamingDriver(initialDataSource, eventStream, loggingSink);

    await deltaDriver.start();

    eventStream.emit({ type: "feature-upsert", feature: { id: 1, message: "Some feature" } });
    eventStream.emit({ type: "feature-upsert", feature: { id: 2, message: "Some feature" } });

}


main().catch(err => {
    console.error("Example failed:", err);
    process.exit(1);
});
