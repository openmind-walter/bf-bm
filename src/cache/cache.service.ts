import { Injectable, OnModuleDestroy } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import Redis from 'ioredis';
import { WorkerPool } from './worker-pool';
@Injectable()
export class CacheService implements OnModuleDestroy {
  private clients: { [name: string]: Redis } = {};
  private workerPool: WorkerPool;
  private retryCounts: { [name: string]: number } = {};
  private readonly MAX_RETRIES = 3;
  constructor(private configService: ConfigService) {
    this.initializeClient(
      this.configService.get<string>('dragonflyClient'),
      this.configService.get<string>('DRAGONFLY_URL'),
    );
    this.initializeClient(
      this.configService.get<string>('redisPubClientFE'),
      this.configService.get<string>('REDIS_FE_URL'),
    );
    this.initializeClient(
      this.configService.get<string>('redisSubClientFE'),
      this.configService.get<string>('REDIS_FE_URL'),
    );
    this.workerPool = new WorkerPool(30);

  }

  private initializeClient(clientName: string, url: string) {
    try {
      const client = new Redis(url);

      this.retryCounts[clientName] = 0;

      client.on('error', (err) => {
        console.error(`❌ Cache client ${clientName} (URL: ${url}) error:`, err);
        this.handleRetry(clientName);
      });

      client.on('end', () => {
        console.warn(`⚠️ Cache client ${clientName} connection ended.`);
        this.handleRetry(clientName);
      });

      client.on('disconnect', () => {
        console.warn(`⚠️ Cache client ${clientName} disconnected from server.`);
        this.handleRetry(clientName);
      });

      client.on('connect', () => {
        this.retryCounts[clientName] = 0;
      });

      this.clients[clientName] = client;
    } catch (err) {
      console.error(` Failed to initialize Cache client ${clientName} (URL: ${url})`, err);
      process.exit(1);
    }
  }

  private handleRetry(clientName: string) {
    this.retryCounts[clientName]++;
    if (this.retryCounts[clientName] > this.MAX_RETRIES) {
      console.error(
        `🚨 Cache client ${clientName} exceeded max retries (${this.MAX_RETRIES}). Exiting...`,
      );
      process.exit(1);
    }
  }

  private shutdownServer(message?: string) {
    console.error(`Shutting down server due  error... ${message}`);
    process.exit(1); // Ensure graceful shutdown
  }

  async get(client: string, key: string): Promise<string | null> {
    const redis = this.getClient(client);
    return redis ? await redis.get(key) : null;
  }

  async set(
    client: string,
    key: string,
    seconds: number,
    value: string,
  ): Promise<string | null> {
    const redis = this.getClient(client);
    return redis ? await redis.setex(key, seconds, value) : null;
  }

  async del(client: string, key: string): Promise<number> {
    const redis = this.getClient(client);
    return redis ? await redis.del(key) : 0;
  }

  async publish(
    client: string,
    channel: string,
    message: string,
  ): Promise<void> {
    const redis = this.getClient(client);
    if (redis) await redis.publish(channel, message);
  }


  getSubscriptionUpdate(client: string, handler: (message: string) => void) {
    const redis = this.getClient(client);
    redis.on('message', (subChannel, message) => {
      this.workerPool.run(async () => handler(message))

    });
  }

  async subscribe(
    client: string,
    channel: string
  ): Promise<void> {
    const redis = this.getClient(client);
    if (redis) {
      await redis.subscribe(channel);

    }
  }

  async ldel(client: string, key: string): Promise<void> {
    const redis = this.getClient(client);
    if (redis) await redis.del(key);
  }

  private getClient(clientName: string): Redis {
    return this.clients[clientName];
  }

  async hset(
    client: string,
    key: string,
    field: string,
    value: string,
  ): Promise<void> {
    const redis = this.getClient(client);
    if (redis) await redis.hset(key, field, value);
  }

  async hGet(
    client: string,
    key: string,
    field: string,
  ): Promise<string | null> {
    const redis = this.getClient(client);
    return redis ? await redis.hget(key, field) : null;
  }

  async hDel(client: string, key: string, field: string): Promise<boolean> {
    const redis = this.getClient(client);
    if (redis) {
      const result = await redis.hdel(key, field);
      return result > 0; // hdel returns the number of fields removed, if any
    }
    return false;
  }



  pipeline(clientName: string) {
    const client = this.getClient(clientName);
    if (!client) throw new Error(`Cache client ${clientName} not found`);
    return client.pipeline();
  }

  async executePipeline(pipeline) {
    try {
      const results = await pipeline.exec();
      return results;
    } catch (err) {
      console.error('Error executing pipeline:', err);
    }
  }

  async unsubscribe(client: string, channel: string): Promise<void> {
    const redis = this.getClient(client);
    if (redis) {
      await redis.unsubscribe(channel);
    }
  }

  async onModuleDestroy() {
    for (const client of Object.values(this.clients)) {
      await client.quit();
    }
  }
}
