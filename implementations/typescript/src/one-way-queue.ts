export class OneWayQueue {
    private readonly messages: string[] = [];
    private active = false;
    private scheduled: ReturnType<typeof setImmediate> | undefined;
    private closed = false;

    constructor(
        private readonly consume: (message: string) => void | Promise<void>,
        private readonly capacity: number,
        private paused: boolean,
        private readonly isListening: () => boolean,
    ) {}

    admit(message: string): boolean {
        if (!this.isOpen() || this.messages.length + Number(this.active) >= this.capacity) {
            return false;
        }
        this.messages.push(message);
        this.schedule();
        return true;
    }

    pause(): void {
        this.paused = true;
    }

    resume(): void {
        this.paused = false;
        this.schedule();
    }

    close(): void {
        this.closed = true;
        this.messages.length = 0;
        clearImmediate(this.scheduled);
        this.scheduled = undefined;
    }

    private schedule(): void {
        if (!this.isOpen() || this.paused || this.active || this.scheduled || this.messages.length === 0) {
            return;
        }
        this.scheduled = setImmediate(() => {
            this.scheduled = undefined;
            void this.run();
        });
    }

    private async run(): Promise<void> {
        if (!this.isOpen() || this.paused) {
            return;
        }
        const message = this.messages.shift();
        if (message === undefined) {
            return;
        }
        this.active = true;
        try {
            await this.consume(message);
        } catch {
            // The handoff cannot report a later worker failure. Continue with the next job.
        } finally {
            this.active = false;
            this.schedule();
        }
    }

    private isOpen(): boolean {
        // Node stops listening before its close event while active HTTP connections drain.
        if (!this.closed && !this.isListening()) {
            this.close();
        }
        return !this.closed;
    }
}
