import { Injectable } from '@nestjs/common';
import { LoggerService } from 'src/common/logger.service';
import * as http from 'http';
import { MarketCatalogue, MarketData } from './model/marketCatalogue';
import { ConfigService } from '@nestjs/config';
import axios, { AxiosInstance } from 'axios';
import { MarketBook } from './model/marketBook';
import { Bookmaker } from './model/bookmaker';
import { extractBfStreamStatusValues, filterMarketsWithinHoursUTC } from 'src/common/utlities';
import { MarketUpdate } from 'src/common/model/marketUpdate';


@Injectable()
export class BetfairMarketService {

    private bf_rest_url = "BF_REST_SERVER_URL";
    private axiosInstance: AxiosInstance;
    constructor(
        private logger: LoggerService,
        private configService: ConfigService
    ) {
        this.axiosInstance = axios.create({
            httpAgent: new http.Agent({
                keepAlive: true,
                maxSockets: 100,
                maxFreeSockets: 50,
                timeout: 5000,
            }),
        });

    }
    private marketEventMap = new Map<string, string>();

    private addMarketData(data: MarketData) {
        this.marketEventMap.set(data.marketId, data.event.id);
    }

    getMarketEvent(marketId: string): string | undefined {
        return this.marketEventMap.get(marketId);
    }

    getActiveEvents() {
        return [...this.marketEventMap.values()];
    }

    async getMatchOddsMarkets(eventTypeId: string, onStartUp: boolean = false) {
        try {
            const params = { maxResults: 100 };

            const startHourThreshold = process.env.BF_BM_START_HOUR_THRESHOLD
                ? Number(process.env.BF_BM_START_HOUR_THRESHOLD)
                : null;

            let marketStartTimeTo: null | string = null;


            if (startHourThreshold !== null) {
                const now = new Date();
                const future = new Date(now.getTime() + startHourThreshold * 60 * 60 * 1000);
                marketStartTimeTo = future.toISOString();
            }

            const baseUrl = `${this.configService.get(this.bf_rest_url)}/bf/match-odds-markets/${eventTypeId}${marketStartTimeTo ? `?marketStartTimeTo=${marketStartTimeTo}` : ''
                }`;

            const fetchMarkets = async (applyTurnInPlayEnabled: boolean) => {
                const url = `${baseUrl}&applyTurnInPlayEnabled=${applyTurnInPlayEnabled}`;
                const response = await this.axiosInstance.get(url, { params });
                return response.data?.data as MarketCatalogue[] || [];
            };

            let markets: MarketCatalogue[] = [];

            if (onStartUp) {
                const [inPlayEnabled, inPlayDisabled] = await Promise.all([
                    fetchMarkets(true),
                    fetchMarkets(false)
                ]);
                markets = [...inPlayEnabled, ...inPlayDisabled];
            } else {
                markets = await fetchMarkets(true);
            }

            return markets.map(market => {
                const marketData = MarketData.mapToMarketData(market);
                this.addMarketData(marketData);
                return marketData;
            });

        } catch (error) {
            this.logger.error(`get Betfair's match odds market: ${error}`, BetfairMarketService.name);
            return [];
        }
    }


    async getMarketBookmaker(markets: { marketId: string }[]) {
        if (!markets?.length) return;
        const marketIdChunks = [];
        for (let i = 0; i < markets.length; i += 10) {
            marketIdChunks.push(markets.slice(i, i + 10).map(m => m.marketId));
        }
        const bookmakers = [] as Bookmaker[];
        let requestsInCurrentSecond = 0;
        const serviceId = this.configService.get<string>('serviceId');
        for (let i = 0; i < marketIdChunks.length; i++) {
            if (requestsInCurrentSecond >= 3) {
                // await delay(1000); // Wait 1 second before continuing
                requestsInCurrentSecond = 0; // Reset counter after delay
            }
            const marketIds = marketIdChunks[i];
            const marketsUpdate = await this.getMarketStatusStream(marketIds);
            const bookMakers = marketsUpdate
                ?.map(marketsBook => {
                    const marketData = markets?.find(md => md.marketId == marketsBook.id);
                    if (!marketData) return null;
                    return Bookmaker.mapFromMarketCatalogue(marketData, marketsBook, serviceId);
                })
                .filter(Boolean);

            bookmakers.push(...bookMakers);

            requestsInCurrentSecond++;
        }

        return bookmakers
    }



    async getListOfMarketBook(marketIds: string) {
        try {
            const url = `${this.configService.get(this.bf_rest_url)}/bf/list-market-book`;
            const params = { marketIds, bestPricesDepth: 1 };
            const response = await this.axiosInstance.get(url, { params });
            const marketBooks = response.data?.data as MarketBook[];
            if (!marketBooks || marketBooks?.length == 0) {
                this.logger.info(
                    `get list market book:  not found for marketIds ${marketIds} `,
                    BetfairMarketService.name,
                );
                return [];
            }
            return marketBooks;
        } catch (error) {
            this.logger.error(
                `get list market book: ${error}`,
                BetfairMarketService.name,
            );
            return []
        }
    }


    async getWinMarkets(sportsId) {
        try {
            const params = { maxResults: 100 };
            const url = `${this.configService.get(this.bf_rest_url)}/bf/win-markets/${sportsId}`
            const response = await this.axiosInstance.get(url, { params });
            if (!response.data?.data) return [];
            let markets = response.data?.data as MarketCatalogue[];
            return markets.map(market => {
                const marketData = MarketData.mapToMarketData(market)
                this.addMarketData(marketData)
                return marketData
            })
        }
        catch (error) {
            this.logger.error(`get  betfair's win market: ${error}`, BetfairMarketService.name);
        }
    }




    async getMarketStatusStream(bfMarketIds: string[]) {
        try {

            const market_ids = bfMarketIds.map(m => `bf_${m}`).join(',');
            const body = {
                market_ids,
                return_snapshot: "Y",
                statuses: "2,3"
            }

            const url = `${this.configService.get('BF_FEED_URL')}/market/status`;
            const response = await this.axiosInstance.post(url, body);
            const res = (response.data?.snapshot ? extractBfStreamStatusValues(response.data?.snapshot) : []) as MarketUpdate[];
            return res;
        } catch (error) {
            this.logger.error(
                `get market status stream ${error}`,
                BetfairMarketService.name,
            );
            return []
        }
    }

}
