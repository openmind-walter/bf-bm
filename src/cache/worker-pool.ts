// worker-pool.ts
export class WorkerPool {
  private workers: Promise<void>[] = [];
  private maxConcurrency: number;

  constructor(maxConcurrency: number) {
    this.maxConcurrency = maxConcurrency;
  }

  async run(task: () => Promise<void>): Promise<void> {
    // Wait if we reached max concurrency
    while (this.workers.length >= this.maxConcurrency) {
      await Promise.race(this.workers);
    }

    // Run the task and track it
    const worker = task().finally(() => {
      this.workers = this.workers.filter(w => w !== worker);
    });

    this.workers.push(worker);
    return worker;
  }
}
