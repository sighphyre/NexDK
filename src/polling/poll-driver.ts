import { DataSink, DataSource, HydrationDriver, RefreshOutcome } from "../hydration/hydration-components";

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


export interface RefreshPolicy {
    nextUpdate(): Date;
    updateNeeded(now: Date): boolean;
    onResult(result: RefreshOutcome): void;
}

export class PollingDriver implements HydrationDriver {
    private engine: HydrationEngine;
    private timer?: ReturnType<typeof setInterval>;

    constructor(
        source: DataSource,
        sink: DataSink,
        refreshPolicy: RefreshPolicy,
        private intervalMs: number = 100,
    ) {
        this.engine = new HydrationEngine(source, sink, refreshPolicy);
    }

    async start() {
        if (this.timer) {
            return;
        }

        this.timer = setInterval(() => {
            this.engine.tick().catch(err => {
                console.error("Hydration tick failed:", err);
            });
        }, this.intervalMs);
    }

    async stop() {
        if (!this.timer) {
            return;
        }
        clearInterval(this.timer);
        this.timer = undefined;
    }
}
