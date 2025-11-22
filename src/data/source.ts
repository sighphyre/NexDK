export type Snapshot = {
    features: Record<string, any>;
    segments: Record<string, any>;
    version: number;
}

export interface DataSource {
    pull(push: (snapshot: Snapshot) => Promise<void>): Promise<RefreshOutcome>;
}

export interface DataSink {
    push(snapshot: Snapshot): Promise<void>;
}

export type RefreshOutcome = "success" | "source-failure" | "config-failure" | "rate-limited" | "not-modified";

export type RefreshResult = SuccessResult | FailureResult | ConfigFailureResult | RateLimited | NotModified;

type SuccessResult = {
    outcome: "success"
    snapshot: Snapshot;
    etag: string;
}

type FailureResult = {
    outcome: "source-failure"
    error: Error;
}

type ConfigFailureResult = {
    outcome: "config-failure"
    error: Error;
}

type RateLimited = {
    outcome: "rate-limited"
}

type NotModified = {
    outcome: "not-modified"
}

export interface RefreshPolicy {
    nextUpdate(): Date;
    updateNeeded(now: Date): boolean;
    onResult(result: RefreshOutcome): void;
}

interface HydrationDriver {
    start(): Promise<void>;
    stop(): Promise<void>;
}

export class PollingDriver implements HydrationDriver {
    private engine: HydrationEngine;
    private timer?: ReturnType<typeof setInterval>;

    constructor(
        source: DataSource,
        sink: DataSink,
        refreshPolicy: RefreshPolicy,
        private intervalMs: number,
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

export class StreamingDriver implements HydrationDriver {
    private unsubscribe?: () => void;

    constructor(
        private readonly initialSource: DataSource,
        private readonly eventStream: DeltaEventStream,
        private readonly dataSink: DataSink,
    ) {}

    async start() {
        let lastSnapshot: Snapshot | null = null;

        const outcome = await this.initialSource.pull(async (snapshot) => {
            lastSnapshot = snapshot;
            await this.dataSink.push(snapshot);
        });

        if (!lastSnapshot) {
            throw new Error(
                `StreamingDriver: initialSource did not produce a snapshot (outcome=${outcome})`,
            );
        }

        const reducingSink = new DeltaReducingSink(lastSnapshot, this.dataSink);

        this.unsubscribe = this.eventStream.subscribe(
            async (delta) => {
                try {
                    await reducingSink.apply(delta);
                } catch (err) {
                    console.error("StreamingDriver: failed to apply delta:", err);
                }
            },
            (err) => {
                console.error("StreamingDriver: stream error:", err);
            },
            () => {
                console.warn("StreamingDriver: stream ended");
            },
        );
    }

    async stop() {
        if (this.unsubscribe) {
            this.unsubscribe();
            this.unsubscribe = undefined;
        }
    }
}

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

//bare bones implementation, we just use standard fetch to pull from the Unleash URL
export class HttpDataSource implements DataSource {
    constructor(
        readonly url: string,
        readonly apiKey: string,
        readonly etag?: string,
    ) { }

    async pull(push: (snapshot: Snapshot) => Promise<void>): Promise<RefreshOutcome> {
        const headers: Record<string, string> = {
            "Authorization": this.apiKey,
            "Accept": "application/json",
        };
        if (this.etag) {
            headers["If-None-Match"] = this.etag;
        }

        const response = await fetch(this.url, { headers });

        if (response.status === 200) {
            const data = await response.json();
            const newEtag = response.headers.get("ETag") || "";
            const snapshot: Snapshot = {
                features: data.features,
                segments: data.segments,
                version: data.version,
            };
            await push(snapshot);
            return "success";
        }

        if (response.status === 304) {
            return "not-modified";
        }

        if (response.status === 429) {
            return "rate-limited";
        }

        if (response.status >= 400 && response.status < 500) {
            return "config-failure";
        }

        return "source-failure";
    }
}

export class PollingRefreshPolicy implements RefreshPolicy {
    private intervalMs: number;
    private nextUpdateTime: Date;

    constructor(intervalMs: number) {
        this.intervalMs = intervalMs;
        this.nextUpdateTime = new Date(Date.now() + this.intervalMs);
    }

    nextUpdate(): Date {
        return this.nextUpdateTime;
    }

    updateNeeded(now: Date): boolean {
        return now >= this.nextUpdateTime;
    }

    onResult(result: RefreshOutcome): void {
        this.nextUpdateTime = new Date(Date.now() + this.intervalMs);
    }
}

// Write to all child data sinks, returning control when all are finished but not necessarily successfully
export class FanOutDataSink implements DataSink {
    private sinks: DataSink[];

    constructor(...sinks: DataSink[]) {
        this.sinks = sinks;
    }

    async push(snapshot: Snapshot): Promise<void> {
        const promises = this.sinks.map(s => s.push(snapshot));
        await Promise.allSettled(promises);
    }
}

// a data source that unions N child data sources, when data is requested, we try to fetch all at the same time,
// as soon as anyone of those returns a success, we return that result, otherwise we wait for all to fail and return the last failure
export class UnionDataSource implements DataSource {
    private sources: DataSource[];
    constructor(...sources: DataSource[]) {
        this.sources = sources;
    }

    async pull(push: (snapshot: Snapshot) => Promise<void>): Promise<RefreshOutcome> {
        return new Promise<RefreshOutcome>((resolve, reject) => {
            let settled = false;
            let pending = this.sources.length;
            for (const source of this.sources) {
                source.pull(push).then(result => {
                    if (settled) {
                        return;
                    }
                    if (result === "success" || result === "not-modified") {
                        settled = true;
                        resolve(result);
                    } else {
                        pending -= 1;
                        if (pending === 0) {
                            settled = true;
                            resolve(result); // return the last result, even if it's a failure
                        }
                    }
                }).catch(err => {
                    pending -= 1;
                    if (pending === 0 && !settled) {
                        settled = true;
                        reject(err);
                    }
                });
            }
        });
    }
}

export interface BackoffOptions {
    baseDelayMs: number;
    maxDelayMs: number;
}

export class BackoffRefreshPolicy implements RefreshPolicy {
    private backoffUntil?: Date;
    private consecutiveFailures = 0;

    constructor(
        private readonly inner: RefreshPolicy,
        private readonly options: BackoffOptions,
    ) { }

    nextUpdate(): Date {
        const baseNext = this.inner.nextUpdate();
        if (!this.backoffUntil) {
            return baseNext;
        }
        return this.backoffUntil > baseNext ? this.backoffUntil : baseNext;
    }

    updateNeeded(now: Date): boolean {
        if (this.backoffUntil && now < this.backoffUntil) {
            return false;
        }
        return this.inner.updateNeeded(now);
    }

    onResult(outcome: RefreshOutcome): void {
        const { baseDelayMs, maxDelayMs } = this.options;

        if (outcome === "success" || outcome === "not-modified") {
            this.consecutiveFailures = 0;
            this.backoffUntil = undefined;
        } else {
            this.consecutiveFailures += 1;

            let severityFactor = 1;
            switch (outcome) {
                case "rate-limited":
                    severityFactor = 2;
                    break;
                case "config-failure":
                    severityFactor = 4;
                    break;
                case "source-failure":
                default:
                    severityFactor = 1;
                    break;
            }

            const exponent = Math.max(0, this.consecutiveFailures - 1);
            const rawDelay =
                baseDelayMs * severityFactor * Math.pow(2, exponent);
            const cappedDelay = Math.min(rawDelay, maxDelayMs);

            this.backoffUntil = new Date(Date.now() + cappedDelay);
        }

        this.inner.onResult(outcome);
    }
}

export interface JitterOptions {
    jitterFactor: number;
}

export class JitterRefreshPolicy implements RefreshPolicy {
    private jitteredNext?: Date;

    constructor(
        private readonly inner: RefreshPolicy,
        private readonly options: JitterOptions,
    ) { }

    nextUpdate(): Date {
        if (this.jitteredNext) {
            return this.jitteredNext;
        }
        return this.inner.nextUpdate();
    }

    updateNeeded(now: Date): boolean {
        const next = this.nextUpdate();
        return now >= next;
    }

    onResult(outcome: RefreshOutcome): void {
        this.inner.onResult(outcome);

        const { jitterFactor } = this.options;

        // If jitter disabled, just mirror inner's schedule.
        // You probably don't want to be here but it's nice to be safe
        if (jitterFactor <= 0) {
            this.jitteredNext = this.inner.nextUpdate();
            return;
        }

        const baseNext = this.inner.nextUpdate();
        const now = new Date();
        const intervalMs = baseNext.getTime() - now.getTime();

        if (intervalMs <= 0) {
            this.jitteredNext = baseNext;
            return;
        }

        // Compute +/- jitterFactor * intervalMs
        const range = intervalMs * jitterFactor;
        const delta = (Math.random() * 2 - 1) * range;
        this.jitteredNext = new Date(baseNext.getTime() + delta);
    }
}


export class CompositeDataSource implements DataSource {
    constructor(
        private readonly bootstrapSource: DataSource,
        private readonly apiSource: DataSource,
    ) { }

    async pull(outerPush: (snapshot: Snapshot) => Promise<void>): Promise<RefreshOutcome> {
        let bootstrapOutcome: RefreshOutcome | undefined;
        let apiOutcome: RefreshOutcome | undefined;

        let apiApplied = false;

        const bootstrapPush = async (snapshot: Snapshot) => {
            if (apiApplied) {
                return;
            }
            await outerPush(snapshot);
        };

        // This is a domain decision: the API is the authoritative source, so if it
        // returns data, we overwrite bootstrapping
        const apiPush = async (snapshot: Snapshot) => {
            apiApplied = true;
            await outerPush(snapshot);
        };

        const bootstrapPromise = this.bootstrapSource
            .pull(bootstrapPush)
            .then(o => { bootstrapOutcome = o; })
            .catch(err => {
                if (!bootstrapOutcome) {
                    bootstrapOutcome = "source-failure";
                }
            });

        const apiPromise = this.apiSource
            .pull(apiPush)
            .then(o => { apiOutcome = o; })
            .catch(err => {
                if (!apiOutcome) {
                    apiOutcome = "source-failure";
                }
            });

        // This is a little hack so that we don't have to fight the promise API to death
        // if the API call has returned we don't actually have to wait for bootstrapping to complete
        // but it's also safe and cheap to do so since the caller isn't blocking anything else important going on
        // Ten bucks says Nuno has something more elegant off the top of his head
        await Promise.allSettled([bootstrapPromise, apiPromise]);

        if (apiOutcome === "success" || apiOutcome === "not-modified" || bootstrapOutcome === "success") {
            return "success";
        }

        // The only important failure is the API one, so from the caller's perspective that's what matters
        if (apiOutcome) return apiOutcome;
        if (bootstrapOutcome) return bootstrapOutcome;

        // Life is bad at this point. Nothing we tried has succeeded and we're all out of ideas.
        // Hopefully file backup does something. However, it's not this code's job to decide how to handle that failure
        // only to report that this data source has failed to hydrate successfully
        return "source-failure";
    }
}

export type Delta =
    | { type: "feature-upsert"; feature: any }
    | { type: "feature-delete"; featureName: string }
    | { type: "segment-upsert"; segment: any }
    | { type: "segment-delete"; segmentId: string };

export interface DeltaEventStream {
    subscribe(
        onDelta: (delta: Delta) => void,
        onError?: (err: unknown) => void,
        onEnd?: () => void,
    ): () => void;
}


export class DeltaReducingSink {
    private current: Snapshot;

    constructor(
        initialSnapshot: Snapshot,
        private readonly snapshotSink: DataSink,
    ) {
        this.current = initialSnapshot;
    }

    async apply(delta: Delta): Promise<void> {
        switch (delta.type) {
            case "feature-upsert": {
                const f = delta.feature;
                this.current = {
                    ...this.current,
                    features: {
                        ...this.current.features,
                        [f.name]: f,
                    },
                };
                break;
            }
            case "feature-delete": {
                const { [delta.featureName]: _, ...rest } = this.current.features;
                this.current = {
                    ...this.current,
                    features: rest,
                };
                break;
            }
            case "segment-upsert": {
                const s = delta.segment;
                this.current = {
                    ...this.current,
                    segments: {
                        ...this.current.segments,
                        [s.id]: s,
                    },
                };
                break;
            }
            case "segment-delete": {
                const { [delta.segmentId]: __, ...restSeg } = this.current.segments;
                this.current = {
                    ...this.current,
                    segments: restSeg,
                };
                break;
            }
        }

        this.current = {
            ...this.current,
            version: this.current.version + 1,
        };

        // Push updated snapshot into the normal pipeline
        await this.snapshotSink.push(this.current);
    }

    getSnapshot(): Snapshot {
        return this.current;
    }
}
