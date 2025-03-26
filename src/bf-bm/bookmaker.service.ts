import { Injectable, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Cron } from '@nestjs/schedule';
import { CacheService } from 'src/cache/cache.service';
import { LoggerService } from 'src/common/logger.service';
import { BetfairMarketService } from './betfair.market.service';
import { MarketData } from './model/marketCatalogue';
import { Bookmaker, getMarketRunnerUpdateStatus, getMarketUpdateStatus } from './model/bookmaker';
import { CachedKeys } from 'src/common/cachedKeys';
import { FeedService } from 'src/feed/feed.service';
import { MarketUpdate } from 'src/common/model/marketUpdate';
import { WhiteLabelService } from './white.label.service';
import { Subject } from 'rxjs';
import { takeUntil, filter, distinctUntilChanged, debounceTime, switchMap } from 'rxjs/operators';

@Injectable()
export class BookmakerService implements OnModuleInit, OnModuleDestroy {
    private destroy$ = new Subject<void>();
    constructor(
        private logger: LoggerService,
        private cacheService: CacheService,
        private configService: ConfigService,
        private betfairMarketService: BetfairMarketService,
        private feedService: FeedService,
        private whiteLabelService: WhiteLabelService

    ) { }

    onModuleInit() {
        this.updateBFBookmakers();
        this.subscribeToFeedMarketUpdate();
        this.subscribeNewWhiteLabelUpdate();
    }


    @Cron(`0 0 */${process.env.SB_EVENT_CORN_HOUR ?? 2} * * *`)
    async updateBFBookmakers(newWhiteLabels?: number[]) {
        try {
            const eventTypeIds = this.configService.get<string[]>("eventTypeId");
            const bookmakerList = []
            for (let eventTypeId of eventTypeIds) {
                const markets = await this.betfairMarketService.getEventMarkets(eventTypeId) as MarketData[];
                if (markets?.length > 0) {
                    const bookmakers = await this.betfairMarketService.getMarketBookmaker(markets);
                    await this.cacheBookmakersByWhiteLabel(bookmakers, newWhiteLabels);
                    bookmakerList.push(...bookmakers)

                }
            }
            this.applyToMarketUpdate(bookmakerList);
        } catch (error) {
            this.logger.error(`update BF Bookmakers: ${error.message}`, BookmakerService.name);
        }
    }


    private async cacheBookmakersByWhiteLabel(bookmakers: Bookmaker[], newWhiteLabels?: number[]) {
        try {
            const wls = newWhiteLabels ? newWhiteLabels : this.whiteLabelService.getActiveWhiteLabelsId();
            const client = this.configService.get('dragonflyClient');
            const hashKey = this.configService.get('sbHashKey');
            await Promise.all(
                wls.flatMap(wl =>
                    bookmakers.map(bookmaker => {
                        const serviceId = `${wl}-${bookmaker.serviceId}`
                        const topic = CachedKeys.getBookMakerPub(bookmaker.marketId, wl,
                            bookmaker.serviceId,
                            bookmaker.providerId);
                        const field = CachedKeys.getBookMakerHashField(
                            bookmaker.eventId,
                            serviceId,
                            bookmaker.providerId
                        );
                        return this.cacheService.hset(client, hashKey, field, JSON.stringify({ ...bookmaker, serviceId, topic }));
                    })
                )
            );
        } catch (error) {
            this.logger.error(`cache bookmakers by whiteLabel: ${error.message}`, BookmakerService.name);
        }
    }

    private applyToMarketUpdate(bookmakerMarkets: Bookmaker[]) {
        const topics = bookmakerMarkets.map(Bookmaker => `bf_${Bookmaker.marketId?.replace('2.', '1.')}`);
        this.feedService.subscribeToFeed(topics)

    }








    private subscribeToFeedMarketUpdate() {
        this.feedService.getMarketUpdate()
            .pipe(
                filter(marketUpdate => !!marketUpdate?.r?.length),
                distinctUntilChanged(),
                takeUntil(this.destroy$)
            )
            .subscribe({
                next: async (marketUpdate: MarketUpdate) => {
                    try {
                        const wls = [1];
                        // this.whiteLabelService.getActiveWhiteLabelsId();
                        const client = this.configService.get('dragonflyClient'); // Redis client for hset
                        const hashKey = this.configService.get('sbHashKey');
                        const redisPubClientFE = this.configService.get('redisPubClientFE');
                        const serviceId = this.configService.get<string>('serviceId');
                        const eventId = this.betfairMarketService.getMarketEvent(marketUpdate.id);

                        const pipeline = this.cacheService.pipeline(client); // Redis pipeline for hset
                        const publishPromises: Promise<void>[] = []; // Collect publish promises

                        for (const wl of wls) {
                            const field = CachedKeys.getBookMakerHashField(eventId, `${wl}-${serviceId}`, "0");

                            const bookmakerData = await this.cacheService.hGet(client, hashKey, field);
                            if (!bookmakerData) continue; // Skip if no data

                            let bookmaker: Bookmaker = JSON.parse(bookmakerData) as Bookmaker;
                            bookmaker.status = marketUpdate?.st ? getMarketUpdateStatus(marketUpdate.st) : bookmaker.status;

                            bookmaker.runners.forEach(runner => {
                                const marketUpdateRunner = marketUpdate.r.find(r => r.id === runner.selectionId);
                                if (!marketUpdateRunner?.ex) return;

                                runner.status = marketUpdateRunner?.st ? getMarketRunnerUpdateStatus(marketUpdateRunner.st) : runner.status;
                                runner.backPrice = marketUpdateRunner.ex.abp?.[0] ?? runner.backPrice;
                                runner.backVolume = marketUpdateRunner.ex.abs?.[0] ?? runner.backVolume;
                                runner.layPrice = marketUpdateRunner.ex.alp?.[0] ?? runner.layPrice;
                                runner.layVolume = marketUpdateRunner.ex.als?.[0] ?? runner.layVolume;
                            });
                            const bookmakerUpdate = JSON.stringify(bookmaker);
                            const marketPubKey = CachedKeys.getBookMakerPub(bookmaker.marketId, wl, bookmaker.serviceId, bookmaker.providerId);
                            // Queue Redis hset command in the pipeline
                            pipeline.hset(hashKey, field, bookmakerUpdate);
                            // Push publish promise separately
                            publishPromises.push(this.cacheService.publish(redisPubClientFE, marketPubKey, bookmakerUpdate));
                        }


                        await this.cacheService.executePipeline(pipeline);
                        await Promise.all(publishPromises);
                    } catch (err) {
                        console.error(" Error receiving market updates:", err);
                    }
                },
                error: (err) => console.error(" Error receiving market updates:", err),
            });
    }


    private subscribeNewWhiteLabelUpdate() {
        this.whiteLabelService.getNewWhiteLabelUpdate()
            .pipe(
                filter(newWhiteLabels => newWhiteLabels.length > 0),
                switchMap(newWhiteLabels => this.updateBFBookmakers(newWhiteLabels))
            )
            .subscribe();
    }

    onModuleDestroy() {
        this.destroy$.next();
        this.destroy$.complete();
    }

}


