import { Injectable, OnModuleInit } from '@nestjs/common';
import { LoggerService } from 'src/common/logger.service';
import { ConfigService } from '@nestjs/config';
import { PendingBet } from './model/penndigBet';
import axios from 'axios';
import { BettingType, SIDE } from 'src/common/model';
import { BetfairMarketService } from './betfair.market.service';
import { MarketBook, MarketStatus, RunnerStatus } from './model/marketBook';
import { chunkArray } from 'src/common/utlities';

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
                const { selectionId, status } = runner;
        
                const matchedBets = pendingBets.filter(
                    bet => bet.MARKET_ID == marketBook.marketId && bet.SELECTION_ID === selectionId
                );
        
                if (matchedBets.length == 0) continue;
        
                const batchSize = 100;
                for (let i = 0; i < matchedBets.length; i += batchSize) {
                    const batch = matchedBets.slice(i, i + batchSize);
                    await Promise.all(
                        batch.map(bet => this.settleBetBasedOnRunnerStatus(bet, status))
                    );
                }
            }
        }
        
    }


    private async settleBetBasedOnRunnerStatus(bet: PendingBet, status: RunnerStatus): Promise<void> {
        const { BF_BET_ID, ID, EVENT_ID, MARKET_ID, SELECTION_ID } = bet;
        let result: SettlementResult | null = null;
        let action = "settlement";
        if (status == RunnerStatus.WINNER) {
            result = bet.SIDE == SIDE.BACK ? SettlementResult.WON : SettlementResult.LOST;
            await this.betSettlement(BF_BET_ID, result);
        } else if (status == RunnerStatus.LOSER) {
            result = bet.SIDE == SIDE.BACK ? SettlementResult.LOST : SettlementResult.WON;
            await this.betSettlement(BF_BET_ID, result);
        } else if (status == RunnerStatus.REMOVED_VACANT || status == RunnerStatus.REMOVED) {
            await this.betVoided(ID);
            action = "voided";
        }
        this.logger.info(
            `Bet ${action}: ID=${ID}, Side=${bet.SIDE}, Market ID=${MARKET_ID}, Event=${EVENT_ID}, Selection=${SELECTION_ID}${result ? `, Result=${result}` : ''}`,
            SettlementService.name
        );
    }


    private async getPendingBets() {
        try {
            const serviceId = this.configService.get<string>('serviceId');
            const URL = `${process.env.API_SERVER_URL}/v1/api/sb_placebet/pending/by_betting_service/${BettingType.BOOKMAKER}/${serviceId}`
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


    private async betSettlement(BF_BET_ID, RESULT: SettlementResult) {
        try {
            const respose = (await axios.post(`${this.configService.get("API_SERVER_URL")}/v1/api/sb_placebet/status/update_settled`, { BF_BET_ID, RESULT }))?.data;
            if (!respose?.result || respose?.status == "error") {
                this.logger.error(`Error on  bet settlement: ${respose?.status}`, SettlementService.name);
            }
        } catch (error) {
            this.logger.error(`Error on  bet settlement bf bet id ${BF_BET_ID} ${error?.message}`, SettlementService.name);
        }
    }


    private async betVoided(ID) {
        try {
            const respose = (await axios.post(`${process.env.API_SERVER_URL}/v1/api/sb_placebet/status`,
                { ID, STATUS: 'VOIDED' }))?.data;

            if (!respose?.result || respose?.status == "error") {
                this.logger.error(`Error on  bet settlement: ${respose?.status}`, SettlementService.name);
            }
            else
                this.logger.info(`update place bet to Voided , place bet id: ${ID} response `, SettlementService.name);

        } catch (error) {
            this.logger.error(`Error on bet voided : ${error.message}`, SettlementService.name);
        }

    }

}
