import { HydrationDriver } from "../hydration/hydration-components";

export class ModeCoordinatorDriver implements HydrationDriver {
    pause(): Promise<void> {
        throw new Error("Method not implemented.");
    }
    resume(): Promise<void> {
        throw new Error("Method not implemented.");
    }
    start(): Promise<void> {
        throw new Error("Method not implemented.");
    }
    stop(): Promise<void> {
        throw new Error("Method not implemented.");
    }
}