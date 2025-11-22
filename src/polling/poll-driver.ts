import { DataSink, DataSource, DriverState, HydrationDriver } from "../hydration/hydration-components";
import { RefreshPolicy } from "./refresh-policy";

class HydrationEngine {
    constructor(
        readonly source: DataSource,
        readonly sink: DataSink,
        readonly refreshPolicy: RefreshPolicy,
    ) { }

    async tick() {
        const now = new Date();
        if (!this.refreshPolicy.updateNeeded(now)) {
            return;
        }

        const outcome = await this.source.pull(snapshot => this.sink.push(snapshot));

        this.refreshPolicy.onResult(outcome);
    }
}

export class PollingDriver implements HydrationDriver {
    private engine: HydrationEngine;
    private timer?: ReturnType<typeof setInterval>;
    private state: DriverState = "inactive";

    constructor(
        source: DataSource,
        sink: DataSink,
        refreshPolicy: RefreshPolicy,
        private intervalMs: number = 100,
    ) {
        this.engine = new HydrationEngine(source, sink, refreshPolicy);
    }

    async start() {
        if (this.state === "completed") {
            throw new Error(`Cannot start a completed driver`);
        }
        if (this.state !== "inactive" || this.timer) {
            return
        }

        this.state = "active";

        this.timer = setInterval(() => {
            if (this.state !== "active") {
                return;
            }
            this.engine.tick().catch(err => {
                console.error("Hydration tick failed:", err);
            });
        }, this.intervalMs);
    }

    pause(): Promise<void> {
        if (this.state === "completed") {
            throw new Error(`Cannot pause a completed driver`);
        }
        this.state = "paused";
        return Promise.resolve();
    }

    resume(): Promise<void> {
        if (this.state === "completed") {
            throw new Error(`Cannot resume a completed driver`);
        }
        this.state = "active";
        return Promise.resolve();
    }

    async stop() {
        if (!this.timer || this.state === "completed") {
            return;
        }
        this.state = "completed";
        clearInterval(this.timer);
        this.timer = undefined;
    }
}
