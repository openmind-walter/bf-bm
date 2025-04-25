import { Injectable, OnModuleInit } from '@nestjs/common';
import { LoggerService } from 'src/common/logger.service';
import { ConfigService } from '@nestjs/config';
import { PendingBet } from './model/penndigBet';
import axios from 'axios';
import { BettingType, SIDE } from 'src/common/model';
import { BetfairMarketService } from './betfair.market.service';
import { MarketBook, MarketbookRunner, MarketStatus, RunnerStatus } from './model/marketBook';
import { chunkArray } from 'src/common/utlities';
import { EventResult } from './model/eventResult';
import { BookmakerRunnerStaus } from './model/bookmaker';

enum SettlementResult {
    'WON' = "WON",
    "LOST" = "LOST",
    "VOIDED" = "VOIDED"
}

@Injectable()
export class SettlementService implements OnModuleInit {

    private isSettling = false;
    constructor(
        private logger: LoggerService,
        private configService: ConfigService,
        private betfairMarketService: BetfairMarketService
    ) { }

    onModuleInit() {
        this.settlePendingBet();
        setInterval(async () => {
            if (this.isSettling) return;
            this.isSettling = true;
            try {
                await this.settlePendingBet();
            } catch (error) {
                this.logger.error(`Error settling pending bets: ${error.message}`, SettlementService.name);
            } finally {
                this.isSettling = false;
            }
        }, 120000);
    }




    private async settlePendingBet(): Promise<void> {
        const pendingBets = await this.getPendingBets();
        if (!pendingBets?.length) return;
        const uniqueMarketIds = [...new Set(pendingBets.map(bet => bet.MARKET_ID.replace('2.', '1.')))];

        const marketIdChunks = chunkArray(uniqueMarketIds, 5);
        let marketBooks: MarketBook[] = [];

        for (const chunk of marketIdChunks) {
            const books = await this.betfairMarketService.getListOfMarketBook(chunk.join(','));
            marketBooks = marketBooks.concat(books);
            await new Promise(resolve => setTimeout(resolve, 500));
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
            for (const runner of marketBook.runners) {

                const matchedBets = pendingBets.filter(
                    bet => bet.MARKET_ID == marketBook.marketId
                );
                if (matchedBets.length == 0) continue;
                const outcome = marketBook.runners.find(r => r.status == RunnerStatus.WINNER)?.selectionId || -1;
                const batchSize = 100;
                for (let i = 0; i < matchedBets.length; i += batchSize) {
                    const batch = matchedBets.slice(i, i + batchSize);
                    await Promise.all(
                        batch.map(bet => this.settleBetBasedOnOutcome(bet, outcome, marketBook))
                    );
                }
            }
        }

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


    private async getPendingBets() {
        try {
            const serviceId = this.configService.get<string>('serviceId');
            const URL = `${process.env.API_SERVER_URL}/v1/api/sb_placebet/pending/betting_service/${BettingType.BOOKMAKER}/${serviceId}`
            const response = (await axios.get(URL))?.data;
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
                this.logger.error(`Error on  saveSettlementResult: ${response?.data} ,${JSON.stringify(eventResult)}`, SettlementService.name);
            }
        } catch (error) {
            this.logger.error(`Error on  saveSettlementResult: ${error}`, SettlementService.name);
        }

    }

}
