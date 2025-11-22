import { DataSink, DataSource, HydrationDriver, Snapshot } from "../hydration/hydration-components";

export class StreamingDriver implements HydrationDriver {
    private unsubscribe?: () => void;

    constructor(
        private readonly initialSource: DataSource,
        private readonly eventStream: DeltaEventStream,
        private readonly dataSink: DataSink,
    ) { }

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
