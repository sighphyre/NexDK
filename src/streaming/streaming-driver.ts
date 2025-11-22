import { DataSink, DataSource, DriverState, Feature, HydrationDriver, Segment, Snapshot } from "../hydration/hydration-components";

export class StreamingDriver implements HydrationDriver {
    private unsubscribe?: () => void;
    private state: DriverState = "inactive";
    private reducingSink?: DeltaReducingSink;

    constructor(
        private readonly initialSource: DataSource,
        private readonly eventStream: DeltaEventStream,
        private readonly dataSink: DataSink,
    ) { }

    async start() {
        if (this.state === "completed") {
            throw new Error(`Cannot start a completed driver`);
        }
        if (this.state !== "inactive" || this.unsubscribe) {
            return
        }

        this.state = "active";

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

        this.reducingSink = new DeltaReducingSink(lastSnapshot, this.dataSink);

        this.unsubscribe = this.eventStream.subscribe(
            async (delta) => {
                try {
                    await this.reducingSink?.apply(delta);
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

    async pause(): Promise<void> {
        if (this.state !== "active") {
            return;
        }

        this.state = "paused";

        if (this.unsubscribe) {
            this.unsubscribe();
            this.unsubscribe = undefined;
        }
    }

    async resume(): Promise<void> {
        if (this.state === "active") {
            return;
        }


        if (this.state === "completed") {
            throw new Error(`Cannot resume a completed driver`);
        }
        if (!this.reducingSink) {
            throw new Error("StreamingDriver: internal error, no reducingSink");
        }
        if (this.unsubscribe) {
            this.state = "active";
            return;
        }

        this.state = "active";

        this.unsubscribe = this.eventStream.subscribe(
            async (delta) => {
                if (this.state !== "active") return;
                try {
                    await this.reducingSink!.apply(delta);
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

export interface FeatureDelta {
    events: DeltaEvent[];
}

export type DeltaEvent =
    | FeatureUpdated
    | FeatureRemoved
    | SegmentUpdated
    | SegmentRemoved
    | Hydration;

export type FeatureUpdated = {
    type: 'feature-updated';
    eventId: number;
    feature: Feature;
};

export type FeatureRemoved = {
    type: 'feature-removed';
    eventId: number;
    featureName: string;
    project: string;
};

export type SegmentUpdated = {
    type: 'segment-updated';
    eventId: number;
    segment: Segment;
};

export type SegmentRemoved = {
    type: 'segment-removed';
    eventId: number;
    segmentId: number;
};

export type Hydration = {
    type: 'hydration';
    eventId: number;
    features: Feature[];
    segments: Segment[];
};

export interface DeltaEventStream {
    subscribe(
        onDelta: (delta: FeatureDelta) => void,
        onError?: (err: unknown) => void,
        onEnd?: () => void,
    ): () => void;
}


const applyDeltaToSnapshot = (snapshot: Snapshot, delta: DeltaEvent): Snapshot => {
    switch (delta.type) {
        case "feature-updated": {
            const newFeatures = snapshot.features.filter(feat => feat.name !== delta.feature.name);
            newFeatures.push(delta.feature);
            return {
                ...snapshot,
                features: newFeatures,
            };
        }
        case "feature-removed": {
            const newFeatures = snapshot.features.filter(f => f.name !== delta.featureName);
            return {
                ...snapshot,
                features: newFeatures,
            };

        }
        case "segment-updated": {
            const newSegments = snapshot.segments.filter(seg => seg.id !== delta.segment.id);
            newSegments.push(delta.segment);
            return {
                ...snapshot,
                segments: newSegments,
            };
        }
        case "segment-removed": {
            const newSegments = snapshot.segments.filter(s => s.id !== delta.segmentId);
            return {
                ...snapshot,
                segments: newSegments,
            };
        }
        case "hydration": {
            return {
                ...snapshot,
                features: delta.features,
                segments: delta.segments,
            };
        }
    }
}

export class DeltaReducingSink {
    private current: Snapshot;

    constructor(
        initialSnapshot: Snapshot,
        private readonly snapshotSink: DataSink,
    ) {
        this.current = initialSnapshot;
    }

    async apply(delta: FeatureDelta): Promise<void> {
        // console.log("DeltaReducingSink: applying delta", delta);
        this.current = delta.events.reduce(applyDeltaToSnapshot, this.current);

        await this.snapshotSink.push(this.current);
    }

    getSnapshot(): Snapshot {
        return this.current;
    }
}
