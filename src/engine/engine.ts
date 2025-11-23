// This is implemented by Yggdrasil, but hand rolled implementations can be fine

import { Feature, Segment, ApiClientFeatures as ApiClientFeatures } from "../types/domain-types";
import { DataSink } from "../types/base-types";

class FeatureSet {

    features: Record<string, Feature>;
    segments: Record<string, Segment>;

    constructor(snapshot: ApiClientFeatures) {

        const features = {} as Record<string, Feature>;
        for (const feature of snapshot.features) {
            features[feature.name] = feature;
        }
        this.features = features;

        const segments = {} as Record<string, Segment>;
        for (const segment of snapshot.segments) {
            segments[segment.id] = segment;
        }
        this.segments = segments;
    }
}

export class Engine implements DataSink {
    private featureSet: FeatureSet | null = null;

    // this is called takeState in Yggdrasil
    accept(snapshot: ApiClientFeatures): Promise<void> {
        this.featureSet = new FeatureSet(snapshot);
        return Promise.resolve();
    }

    isEnabled(featureName: string, context?: any): boolean {
        return this.featureSet?.features[featureName]?.enabled || false;
    }

    getVariant(featureName: string, context?: any): string {
        return this.featureSet?.features[featureName] || "default" as any;
    }
}