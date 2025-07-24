import { Injectable, OnModuleInit } from '@nestjs/common';
import { LoggerService } from 'src/common/logger.service';
import { PendingBet } from './model/penndigBet';
import axios from 'axios';
import { BettingType, SIDE } from 'src/common/model';
import { BetfairMarketService } from './betfair.market.service';
import { MarketBook, MarketStatus, RunnerStatus } from './model/marketBook';
import { chunkArray } from 'src/common/utlities';
import { EventResult } from './model/eventResult';
import { ConfigService } from '@nestjs/config';

enum SettlementResult {
    'WON' = "WON",
    "LOST" = "LOST",
    "VOIDED" = "VOIDED"
}

@Injectable()
export class SettlementService implements OnModuleInit {

    private isSettling = false;

    constructor(
        private configService: ConfigService,
        private logger: LoggerService,
        private betfairMarketService: BetfairMarketService
    ) { }

    async onModuleInit() {
        try {
            await this.settlePendingBet();
            setInterval(async () => {
                if (this.isSettling) return;
                this.isSettling = true;
                try {
                    await this.settlePendingBet();
                } catch (error) {
                    this.logger.error(`Error settling pending bets: ${error.message}`, SettlementService.name);
                    this.isSettling = false;
                } finally {
                    this.isSettling = false;
                }
            }, 60000);
        } catch (error) {
            this.logger.error(`Error settling pending bets: ${error.message}`, SettlementService.name);
        }
    }

    private settleMarketQueue: Promise<void> = Promise.resolve();

    async settleMarket(marketIds: string[]) {
        this.settleMarketQueue = this.settleMarketQueue.then(async () => {
            try {
                // Wait for any ongoing settlePendingBet to finish
                while (this.isSettling) {
                    await new Promise(resolve => setTimeout(resolve, 200));
                }
                const bets = await this.getPendingBetsByMarkets(marketIds);
                if (bets.length > 0)
                    await this.settlePendingBet(bets)
            } catch (error) {
                this.logger.error(`Error on  settle Market: ${error}`, SettlementService.name);
            }
        });
        return this.settleMarketQueue;
    }


    private async settlePendingBet(bets?: PendingBet[]): Promise<void> {
        const pendingBets = bets?.length > 0 ? bets : await this.getPendingBets();
        console.log(`Pending Bets: ${pendingBets.length}`);
        if (!pendingBets?.length) return;

        const uniqueMarketIds = [...new Set(pendingBets.map(bet => bet.MARKET_ID.replace('2.', '1.')))];
        const DELAY_MS = 1000;

        let marketBooks: MarketBook[] = [];

        for (const marketId of uniqueMarketIds) {
            try {
                const books = await this.betfairMarketService.getListOfMarketBook(marketId);
                if (books.length > 0) {
                    marketBooks = marketBooks.concat(books);
                }
            } catch (error) {
                console.error(`Error fetching MarketBook for: ${marketId}`, error);
            }
            await this.delay(DELAY_MS);
        }

        const closedMarketBooks = marketBooks.filter(marketBook => marketBook.status == MarketStatus.CLOSED);
        if (closedMarketBooks.length == 0) return;

        const updatedMarketBooks = closedMarketBooks.map(mb => ({
            ...mb,
            marketId: mb.marketId.replace('1.', '2.'),
        }));

        this.logger.info(
            `Markets to settle: ${updatedMarketBooks.map(m => m.marketId).join(', ')}, ` +
            `Total pending bets: ${pendingBets.length}, ` +
            `Pending markets: ${uniqueMarketIds.join(', ')}`,
            SettlementService.name
        );

        for (const marketBook of updatedMarketBooks) {
            const matchedBets = pendingBets.filter(
                bet => bet.MARKET_ID === marketBook.marketId
            );
            if (matchedBets.length === 0) continue;

            const outcome = marketBook.runners.find(r => r.status === RunnerStatus.WINNER)?.selectionId || -1;

            const batchSize = 100;
            for (let i = 0; i < matchedBets.length; i += batchSize) {
                const batch = matchedBets.slice(i, i + batchSize);
                await Promise.all(
                    batch.map(bet => this.settleBetBasedOnOutcome(bet, outcome, marketBook))
                );
            }
        }
    }


    private delay(ms: number): Promise<void> {
        return new Promise(resolve => setTimeout(resolve, ms));
    }



    private async settleBetBasedOnOutcome(bet: PendingBet, outcome: number, marketBook: MarketBook): Promise<void> {
        const { ID, EVENT_ID, MARKET_ID, SELECTION_ID } = bet;
        let result: SettlementResult | null = null;
        let action = "settlement";
        if (outcome == SELECTION_ID) {
            result = bet.SIDE == SIDE.BACK ? SettlementResult.WON : SettlementResult.LOST;
        } else if (outcome != SELECTION_ID) {
            result = bet.SIDE == SIDE.BACK ? SettlementResult.LOST : SettlementResult.WON;
        } else if (outcome == -1) {
            action = "voided";
        }
        await this.saveSettlementResult(bet.EVENT_ID, bet.MARKET_ID, bet.SELECTION_ID, bet.PROVIDER_ID, marketBook, outcome, BettingType.BOOKMAKER);
        this.logger.info(
            `Bet ${action}: ID=${ID}, Side=${bet.SIDE}, Market ID=${MARKET_ID}, Event=${EVENT_ID}, Selection=${SELECTION_ID}${result ? `, Result=${result}` : ''}`,
            SettlementService.name
        );
    }


    private async getPendingBets(): Promise<PendingBet[]> {
        const pendingBets: PendingBet[] = [];
        try {

            const SPORT_ID = process.env.SPORT_ID;
            const sportId = this.configService.get<string>("SPORT_ID");
            if (!sportId) {
                this.logger.error('ENV SPORT_ID not found! Exiting...', SettlementService.name);
                process.exit(0);
            }
            const sportIds = SPORT_ID == '0' ? this.configService.get<string[]>("eventTypeIds") : SPORT_ID?.split(',') || [];
            const serviceId = this.configService.get<string>('serviceId');

            for (const sportId of sportIds) {
                const url = `${process.env.API_SERVER_URL}/v1/api/bf_placebet/pending/betting_service_sport/${sportId}/${BettingType.BOOKMAKER}/${serviceId}`;

                try {
                    const response = (await axios.get(url))?.data;
                    if (response?.status === 'error') {
                        this.logger.error(`Error fetching pending bets for sportId=${sportId}: ${response?.message || response?.status}`, SettlementService.name);
                        continue;
                    }

                    if (Array.isArray(response?.result)) {
                        pendingBets.push(...response.result);
                    }
                } catch (err) {
                    this.logger.error(`Failed to fetch bets for sportId=${sportId}: ${err.message}`, SettlementService.name);
                }
            }
        } catch (error) {
            this.logger.error(`Error processing pending bets: ${error.message}`, SettlementService.name);
        }

        return pendingBets;
    }

    private async getPendingBetsByMarkets(marketIds: string[]) {
        try {
            if (marketIds.length == 0) return []
            const URL = `${process.env.API_SERVER_URL}/v1/api/bf_placebet/get_pending_unique_by_market`
            const response = (await axios.post(URL, { MARKET_IDS: marketIds.join(',') }))?.data;
            if (response?.status == "error") {
                this.logger.error(`Error fetching SB pending bets: ${response?.status}`, SettlementService.name);
                return [];
            }
            return (response?.result || []) as PendingBet[];
        } catch (error) {
            this.logger.error(`Error get pending Bets from api service ${error.message}`, SettlementService.name);
            return [];
        }
    }


    async saveSettlementResult(EVENT_ID: string, MARKET_ID: string, SELECTION_ID: number, PROVIDER_ID, RESULT: any, OUTCOME, BETTING_TYPE) {

        try {
            const closed_time = new Date().toISOString();
            const eventResult = new EventResult(EVENT_ID, MARKET_ID, SELECTION_ID, PROVIDER_ID, 'SB', closed_time, RESULT, OUTCOME, BETTING_TYPE)
            const url = `${process.env.API_SERVER_URL}/v1/api/events_result`;
            const response = await axios.post(url, eventResult)
            if (response?.data.status != 'ok') {
                this.logger.error(`Error on  saveSettlementResult: ${JSON.stringify(response?.data)} ,${JSON.stringify(eventResult)}`, SettlementService.name);
            }
            else
                await this.updateSettlementResultSB()
            console.log(eventResult, response?.data)
        } catch (error) {
            this.logger.error(`Error on  saveSettlementResult: ${error}`, SettlementService.name);
        }

    }



    async updateSettlementResultSB() {
        try {
            const url = `${process.env.API_SERVER_URL}/v1/api/settlement_sb`;
            const response = await axios.post(url)
            if (response?.data.status != 'ok') {
                this.logger.error(`Error on  update SettlementResult: ${JSON.stringify(response?.data)}`, SettlementService.name);
            }
        } catch (error) {
            this.logger.error(`Error on update Settlement SB: ${error}`, SettlementService.name);
        }
    }

}
