import { Injectable, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { CacheService } from 'src/cache/cache.service';
import { LoggerService } from 'src/common/logger.service';
import { BetfairMarketService } from './betfair.market.service';
import { MarketData } from './model/marketCatalogue';
import { Bookmaker, BookmakerStaus, getMarketRunnerUpdateStatus, getMarketUpdateStatus } from './model/bookmaker';
import { CachedKeys } from 'src/common/cachedKeys';
import { FeedService } from 'src/feed/feed.service';
import { MarketUpdate } from 'src/common/model/marketUpdate';
import { BMConfigService } from './bm.config.service';
import { of, Subject } from 'rxjs';
import { takeUntil, filter, switchMap, timeout, tap, catchError } from 'rxjs/operators';
import { BmFancyConfig } from './model/bmConfig';
import { defulatWhitelLabel, WhiteLabel } from './model/whiteLabel';
import { MarketSettlementQueueService } from './market.settlement.queue.service';


@Injectable()
export class BookmakerService implements OnModuleInit, OnModuleDestroy {
    private destroy$ = new Subject<void>();
    constructor(
        private logger: LoggerService,
        private cacheService: CacheService,
        private configService: ConfigService,
        private betfairMarketService: BetfairMarketService,
        private feedService: FeedService,
        private wlBmConfigService: BMConfigService,
        private marketSettlementQueueService: MarketSettlementQueueService

    ) { }

    onModuleInit() {
        timeout(15000)
        this.updateBFBookmakers();
        this.subscribeToFeedMarketUpdate();
        this.subscribeNewWhiteLabelUpdate();
        this.subscribeBmConifgUpdate();
        setInterval(() => {
            this.updateBFBookmakers().catch(err =>
                this.logger.error(`Error in updateBFBookmakers: ${err.message}`, BookmakerService.name)
            );
        }, 3600000);
    }



    async updateBFBookmakers(newWhiteLabel?: WhiteLabel) {
        try {
            const sportId = this.configService.get<string>("SPORT_ID");
            if (!sportId) {
                this.logger.error('ENV SPORT_ID not found! Exiting...', BookmakerService.name);
                process.exit(0);
            }
            const eventTypeIds = sportId =='0'? this.configService.get<string[]>("eventTypeIds"): sportId?.split(',');
            this.logger.info(`Using SPORT_ID(s): ${eventTypeIds.join(', ')}`, BookmakerService.name);
            const bookmakerList: Bookmaker[] = [];

            const fetchMarketData = async (eventTypeId: string): Promise<MarketData[] | null> => {
                try {
                    if (["1", "2", "4"].includes(eventTypeId)) {
                        return await this.betfairMarketService.getMatchOddsMarkets(eventTypeId) as MarketData[];
                    } else if (["7", "4339"].includes(eventTypeId)) {
                        return await this.betfairMarketService.getWinMarkets(eventTypeId) as MarketData[];
                    }
                    return null;
                } catch (error) {
                    this.logger.error(`Error fetching markets for eventTypeId ${eventTypeId}: ${error.message}`, BookmakerService.name);
                    return null;
                }
            };

            const marketResults = await Promise.all(eventTypeIds.map(fetchMarketData));

            for (let i = 0; i < eventTypeIds.length; i++) {
                const eventTypeId = eventTypeIds[i];
                const markets = marketResults[i];

                if (markets && markets?.length > 0) {
                    // this.logger.info(`Fetched ${markets.length} markets for eventTypeId ${eventTypeId}`, BookmakerService.name);

                    try {
                        const bookmakers = await this.betfairMarketService.getMarketBookmaker(markets);
                        await this.cacheBookmakersByWhiteLabel(bookmakers, newWhiteLabel);
                        bookmakerList.push(...bookmakers);
                    } catch (error) {
                        this.logger.error(`Error processing bookmakers for eventTypeId ${eventTypeId}: ${error.message}`, BookmakerService.name);
                    }
                }
            }

            this.applyToMarketUpdate(bookmakerList);
        } catch (error) {
            this.logger.error(`updateBFBookmakers failed: ${error.message}`, BookmakerService.name);
        }
    }


    private async cacheBookmakersByWhiteLabel(bookmakers: Bookmaker[], newWhiteLabel?: WhiteLabel) {
        try {
            const wls = newWhiteLabel ? [newWhiteLabel] : await this.wlBmConfigService.getActiveWhiteLabelsId();
            const bmConfigs = await this.wlBmConfigService.getBMConfig();
            if (!bmConfigs || bmConfigs?.length == 0) {
                this.logger.error("boomaker fancy min max config not found", BookmakerService.name);
                return;
            }

            const client = this.configService.get('dragonflyClient');
            const hashKey = this.configService.get('sbHashKey');
            const redisPubClientFE = this.configService.get('redisPubClientFE');
            // const pipeline = this.cacheService.pipeline(client);

            [defulatWhitelLabel, ...wls].forEach(wl => {
                bookmakers.forEach(async (bookmaker) => {
                    const bmConfig = bmConfigs.find(c => c?.whiteLabelId == wl.ID) ?? bmConfigs.find(c => !c?.whiteLabelId)
                    bookmaker.minBet = bmConfig?.minBetSize! > 0 ? bmConfig.minBetSize : undefined;
                    bookmaker.maxBet = bmConfig?.maxBetSize! > 0 ? bmConfig.maxBetSize : undefined;

                    if (!bookmaker.minBet) delete bookmaker.minBet;
                    if (!bookmaker.maxBet) delete bookmaker.maxBet;
                    const serviceId = `${wl.ID}-${bookmaker.serviceId}`;
                    const topic = CachedKeys.getBookMakerPub(bookmaker.marketId, wl.ID, bookmaker.serviceId, bookmaker.providerId);
                    const field = CachedKeys.getBookMakerHashField(bookmaker.eventId, serviceId, bookmaker.providerId);
                    let bookmakerData = {
                        ...bookmaker,
                        serviceId,
                        topic,
                        isVeiled: wl?.ENABLE_AUTO_BOOKMAKER == false ? 1 : 0
                    };

                    const bm = await this.cacheService.hGet(client, hashKey, field);
                    if (!bm && bookmakerData.isVeiled == 1) return
                    else if (bm && bookmakerData.isVeiled == 1) {
                        bookmakerData = { ...bookmakerData, status: BookmakerStaus.SUSPENDED }
                    }
                    const bookmakerDataString = JSON.stringify(bookmakerData)
                    // pipeline.hset(hashKey, field, bookmakerDataString);
                    this.cacheService.hset(client, hashKey, field, bookmakerDataString)
                    this.cacheService.publish(redisPubClientFE, topic, bookmakerDataString).catch(err =>
                        this.logger.error(`Error publishing bookmaker data for ${topic}: ${err.message}`, BookmakerService.name)
                    );
                });
            });
            //  await this.cacheService.executePipeline(pipeline);
        } catch (error) {
            this.logger.error(`cacheBookmakersByWhiteLabel: ${error.message}`, BookmakerService.name);
        }
    }

    private applyToMarketUpdate(bookmakerMarkets: Bookmaker[]) {
        const topics = bookmakerMarkets.map(Bookmaker => `bf_${Bookmaker.marketId?.replace('2.', '1.')}`);
        this.feedService.subscribeToFeed(topics)

    }


    private marketUpdateLocks: Map<string, Promise<void>> = new Map();

    private subscribeToFeedMarketUpdate() {
        this.feedService.getMarketUpdate()
            .pipe(
                filter(marketUpdate => !!marketUpdate?.r?.length),
                takeUntil(this.destroy$)
            )
            .subscribe({
                next: (marketUpdate: MarketUpdate) => {
                    const marketId = marketUpdate.id;

                    // Chain the update for this market to maintain order
                    const currentLock = this.marketUpdateLocks.get(marketId) || Promise.resolve();

                    const nextLock = currentLock
                        .catch(() => { }) // swallow previous errors to continue the chain
                        .then(() => this.handleMarketUpdate(marketUpdate));

                    this.marketUpdateLocks.set(marketId, nextLock);

                    // Clean up the lock map after it's done
                    nextLock.finally(() => {
                        if (this.marketUpdateLocks.get(marketId) === nextLock) {
                            this.marketUpdateLocks.delete(marketId);
                        }
                    });
                },
                error: (err) => console.error("Error receiving market updates:", err),
            });
    }
    private async handleMarketUpdate(marketUpdate: MarketUpdate) {
        try {
            const wls = await this.wlBmConfigService.getActiveWhiteLabelsId(true);
            const client = this.configService.get('dragonflyClient');
            const hashKey = this.configService.get('sbHashKey');
            const redisPubClientFE = this.configService.get('redisPubClientFE');
            const serviceId = this.configService.get<string>('serviceId');
            const eventId = this.betfairMarketService.getMarketEvent(marketUpdate.id);
            const pipeline = this.cacheService.pipeline(client);

            const bookmakerDataList = await Promise.allSettled(
                [defulatWhitelLabel, ...wls].map(wl => {
                    const field = CachedKeys.getBookMakerHashField(eventId, `${wl.ID}-${serviceId}`, "0");
                    return this.cacheService.hGet(client, hashKey, field)
                        .then(data => ({ wl: wl.ID, field, data }))
                })
            );

            const publishList: { wl; bookmaker: Bookmaker }[] = [];
            const status = marketUpdate?.st ? getMarketUpdateStatus(marketUpdate.st) : null
            for (const result of bookmakerDataList) {
                if (result.status !== "fulfilled") continue;

                const { wl, field, data } = result.value;
                if (!data) continue;

                let bookmaker: Bookmaker;
                try {
                    bookmaker = JSON.parse(data);
                } catch (e) {
                    console.warn(`JSON parse error for wl ${wl}:`, e);
                    continue;
                }

                bookmaker.status = status ? status : bookmaker.status;
                for (const runner of bookmaker.runners) {
                    const updateRunner = marketUpdate.r.find(r => r.id == runner.selectionId);
                    if (!updateRunner?.ex) continue;

                    if (updateRunner.st != null) {
                        const newStatus = getMarketRunnerUpdateStatus(updateRunner.st);
                        if (runner.status !== newStatus) {
                            runner.status = newStatus;

                        }
                    }
                    runner.backPrice = updateRunner.ex.abp;
                    runner.backVolume = updateRunner.ex.abs;

                    if (["1", "2", "4"].includes(bookmaker.eventType?.id)) {
                        runner.layPrice = updateRunner.ex.alp;
                        runner.layVolume = updateRunner.ex.als;
                    }
                }

                const bookmakerUpdate = JSON.stringify(bookmaker);
                pipeline.hset(hashKey, field, bookmakerUpdate);
                publishList.push({ wl, bookmaker });


            }

            await this.cacheService.executePipeline(pipeline);

            setImmediate(() => {
                for (const { wl, bookmaker } of publishList) {
                    const marketPubKey = CachedKeys.getBookMakerPub(
                        bookmaker.marketId,
                        wl,
                        serviceId,
                        bookmaker.providerId
                    );

                    this.cacheService.publish(redisPubClientFE, marketPubKey, JSON.stringify(bookmaker))
                        .catch(err => {
                            console.error(`Error publishing market update for ${marketPubKey}:`, err);
                        });
                }
            });

            if (status == BookmakerStaus.CLOSED)
                this.marketSettlementQueueService.enqueue(marketUpdate.id.replace('1.','2.'))
        } catch (err) {
            console.error("Error handling market update:", err);
        }
    }

    private subscribeNewWhiteLabelUpdate() {
        this.wlBmConfigService.getNewWhiteLabelUpdate()
            .pipe(
                tap(newWhiteLabel => {
                    // console.log('Received new white label update:', newWhiteLabel);
                }),
                switchMap(newWhiteLabel => this.updateBFBookmakers(newWhiteLabel)),
                catchError(err => {
                    console.error('WhiteLabel update error:', err);
                    return of(null);
                })
            )
            .subscribe();
    }

    private subscribeBmConifgUpdate() {
        this.wlBmConfigService.getBmConfigUpdate()
            .pipe(
                takeUntil(this.destroy$),
                switchMap((bmFancyConfig) => of(this.updateBookmakerWLBMConfgByActiveMarket(bmFancyConfig)))
            )
            .subscribe({
                error: (err) => this.logger.error(`Error in subscribeBmConifgUpdate: ${err.message}`, BookmakerService.name)
            });
    }



    async updateBookmakerWLBMConfgByActiveMarket(bmFancyConfig: BmFancyConfig) {
        try {
            const activeEventIds = this.betfairMarketService.getActiveEvents();
            if (!activeEventIds?.length) return;

            const client = this.configService.get('dragonflyClient');
            const hashKey = this.configService.get('sbHashKey');
            const redisPubClientFE = this.configService.get('redisPubClientFE');
            const serviceId = this.configService.get<string>('serviceId');

            // Pre-fetch white labels & config once
            const [wls, bmConfigs] = await Promise.all([
                this.wlBmConfigService.getActiveWhiteLabelsId(),
                this.wlBmConfigService.getBMConfig()
            ]);

            const targetWhiteLabels = bmFancyConfig?.whiteLabelId && bmFancyConfig?.whiteLabelId != 0
                ? [bmFancyConfig.whiteLabelId]
                : wls;

            await Promise.all(activeEventIds.map(async (eventId) => {
                try {
                    const pipeline = this.cacheService.pipeline(client);

                    const bookmakerDataList = await Promise.all(
                        targetWhiteLabels.map(async (wl) => {
                            const field = CachedKeys.getBookMakerHashField(eventId, `${wl}-${serviceId}`, "0");
                            const data = await this.cacheService.hGet(client, hashKey, field);
                            return { wl, field, data };
                        })
                    );

                    const updates: Promise<any>[] = [];

                    for (const { wl, field, data } of bookmakerDataList) {
                        if (!data) continue;

                        try {
                            const bookmaker: Bookmaker = JSON.parse(data);
                            const bmConfig = bmConfigs.find(c => c?.whiteLabelId == wl) ?? bmConfigs.find(c => !c?.whiteLabelId);

                            bookmaker.minBet = bmConfig?.minBetSize! > 0 ? bmConfig.minBetSize : undefined;
                            bookmaker.maxBet = bmConfig?.maxBetSize! > 0 ? bmConfig.maxBetSize : undefined;

                            if (!bookmaker.minBet) delete bookmaker.minBet;
                            if (!bookmaker.maxBet) delete bookmaker.maxBet;

                            const bookmakerUpdate = JSON.stringify(bookmaker);
                            const marketPubKey = CachedKeys.getBookMakerPub(bookmaker.marketId, wl, serviceId, bookmaker.providerId);

                            pipeline.hset(hashKey, field, bookmakerUpdate);

                            updates.push(
                                this.cacheService.publish(redisPubClientFE, marketPubKey, bookmakerUpdate).catch(err =>
                                    this.logger.error(`Error publishing market update for ${marketPubKey}: ${err.message}`, BookmakerService.name)
                                )
                            );
                        } catch (e) {
                            this.logger.error(`Error processing bookmaker for ${field}: ${e.message}`, BookmakerService.name);
                        }
                    }

                    await Promise.all([this.cacheService.executePipeline(pipeline), ...updates]);

                } catch (error) {
                    this.logger.error(`Error updating bookmakers for eventId ${eventId}: ${error.message}`, BookmakerService.name);
                }
            }));

        } catch (error) {
            this.logger.error(`updateBookmakerWLByActiveMarket failed: ${error.message}`, BookmakerService.name);
        }
    }

    onModuleDestroy() {
        this.destroy$.next();
        this.destroy$.complete();
    }



}


