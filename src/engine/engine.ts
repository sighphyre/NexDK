// This is implemented by Yggdrasil, but hand rolled implementations can be fine

import { DataSink, Snapshot } from "../hydration/hydration-components";

class Engine implements DataSink {
    private snapshot: Snapshot | null = null;

    push(snapshot: Snapshot): Promise<void> {
        this.snapshot = snapshot;
        return Promise.resolve();
    }

    isEnabled(featureName: string, context: any): boolean {
        // take a snapshot so we can work without blocking the hydration process
        // because this is immutable from our perspective, we don't care if the data sink
        // wants to update it because we'll continue to operate on this for the request lifetime
        const snapshot = this.snapshot;

        return snapshot ? !!snapshot.features[featureName] : false;
    }

    getVariant(featureName: string, context: any): string {
        const snapshot = this.snapshot;

        return "default";
    }
}