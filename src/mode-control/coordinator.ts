import { HydrationDriver } from "../hydration/hydration-components";


export type FetchMode = "polling" | "streaming";

export class FetchModeController {
    constructor(private mode: FetchMode) { }

    private listener?: (mode: FetchMode) => void;

    setServerMode(mode: FetchMode) {
        if (mode === this.mode) return;
        this.mode = mode;
        this.listener?.(this.mode);
    }

    getMode(): FetchMode {
        return this.mode;
    }

    onChange(listener: (mode: FetchMode) => void) {
        this.listener = listener;
    }
}


export class ModeCoordinatorDriver implements HydrationDriver {
    private currentMode: FetchMode;

    constructor(
        private readonly fetchMode: FetchModeController,
        private readonly polling: HydrationDriver,
        private readonly streaming: HydrationDriver,
    ) {
        this.currentMode = fetchMode.getMode();
    }

    async start(): Promise<void> {
        await this.applyMode(this.currentMode);

        this.fetchMode.onChange((mode) => {
            void this.applyMode(mode);
        });
    }

    private async applyMode(mode: FetchMode): Promise<void> {
        this.currentMode = mode;

        if (mode === "polling") {
            await this.streaming.pause();
            await this.polling.start();
        } else {
            await this.polling.pause();
            await this.streaming.start();
        }
    }

    async pause(): Promise<void> {
        await this.polling.pause();
        await this.streaming.pause();
    }

    async stop(): Promise<void> {
        await this.polling.stop();
        await this.streaming.stop();
    }
}
