import { Injectable, Logger } from '@nestjs/common';
import { SettlementService } from './settlement.service';

@Injectable()
export class MarketSettlementQueueService {
  private readonly logger = new Logger(MarketSettlementQueueService.name);

  private queue: Set<string> = new Set();
  private retryCounts: Map<string, number> = new Map();
  private isProcessing = false;

  private readonly MAX_ATTEMPTS = 3;
  private readonly BATCH_SIZE = 5;

  constructor(
    private readonly settlementService: SettlementService,
  ) {}

  enqueue(marketId: string) {
    if (this.queue.has(marketId)) {
      this.logger.debug(`Market ${marketId} is already in queue`);
      return;
    }

    this.queue.add(marketId);
    this.retryCounts.set(marketId, 0);
    this.processQueue();
  }

  private async processQueue() {
    if (this.isProcessing) return;
    this.isProcessing = true;

    while (this.queue.size > 0) {
      const batch: string[] = [];

      for (const id of this.queue) {
        if (batch.length >= this.BATCH_SIZE) break;
        batch.push(id);
      }


      batch.forEach(id => this.queue.delete(id));

      try {
        this.logger.log(`Settling batch: ${batch.join(', ')}`);
        await this.settlementService.settleMarket(batch); 

        batch.forEach(id => this.retryCounts.delete(id));
      } catch (error) {
        this.logger.warn(`Batch processing failed: ${error.message}`);

        for (const id of batch) {
          const attempt = (this.retryCounts.get(id) ?? 0) + 1;

          if (attempt < this.MAX_ATTEMPTS) {
            this.retryCounts.set(id, attempt);
            this.queue.add(id);
          } else {
            this.logger.error(`Market ${id} failed after ${this.MAX_ATTEMPTS} attempts`);
            this.retryCounts.delete(id);
          }
        }
      }
    }

    this.isProcessing = false;
  }
}

