import { BMConfig } from "./bmConfig";
import { MarketBook, MarketbookRunner, RunnerStatus } from "./marketBook";
import { Competition, EventType, MarketData, RunnerCatalogue } from "./marketCatalogue";

export class BookmakerRunner {
    selectionId: number;
    runnerName: string;
    backPrice: number;
    layPrice: number;
    backVolume: number;
    layVolume: number;
    handicap: number;
    sort: number;
    status: BookmakerRunnerStaus;

    static mapFromMarketCatalogueRunner(sort, marketRunner: RunnerCatalogue, marketbookRunner: MarketbookRunner, eventTypeId) {
        let bookmakerRunner = new BookmakerRunner();
        bookmakerRunner.selectionId = marketRunner.selectionId;
        bookmakerRunner.runnerName = marketRunner.runnerName;
        bookmakerRunner.backPrice = marketbookRunner?.ex?.availableToBack[0]?.price || 0;
        bookmakerRunner.backVolume = marketbookRunner?.ex?.availableToBack[0]?.size || 0;
        if ((["1", "2", "4"].includes(eventTypeId))) {
            bookmakerRunner.layPrice = marketbookRunner?.ex?.availableToLay[0]?.price || 0;
            bookmakerRunner.layVolume = marketbookRunner?.ex?.availableToLay[0]?.size || 0;
        }
        bookmakerRunner.handicap = 0;
        bookmakerRunner.sort = sort;
        bookmakerRunner.status = marketbookRunner.status != RunnerStatus.ACTIVE ? BookmakerRunnerStaus.CLOSED : BookmakerRunnerStaus.ACTIVE;
        return bookmakerRunner;
    }

}

export enum BookmakerRunnerStaus {
    ACTIVE = "ACTIVE",
    LOSER = "LOSER",
    BALL_RUNNING = "BALL_RUNNING",
    CLOSED = "CLOSED",
    SUSPENDED = "SUSPENDED",
    REMOVED = "REMOVED",
    WINNER = "WINNER"
}


export class Bookmaker {
    providerId: string;
    serviceId: string;
    marketId: string;
    name: string;
    eventId: string;
    eventName?: string;
    minBet?: number;
    maxBet?: number
    isActive: number;
    bettingType: string;
    betAllow: number;
    type: BookmakerType;
    status: BookmakerStaus;
    maxProfit: number;
    betDelay: number;
    oddType: BookmakerOddType;
    offPlayMaxBet: number;
    isOtherRateActive: number;
    eventType?: EventType;
    competition?: Competition;
    descriptionPrefix: string;
    runners: BookmakerRunner[];
    topic?: string

    static mapFromMarketCatalogue(marketCatalogue: MarketData, marketBook: MarketBook, serviceId, bmConfig?: BMConfig) {
        let bookmaker = new Bookmaker();
        bookmaker.name = "Bookmaker"
        bookmaker.marketId = marketCatalogue?.marketId?.replace("1.", "2."),
            bookmaker.bettingType = BookmakerType.MATCH_ODDS;
        bookmaker.eventId = marketCatalogue?.event?.id;
        bookmaker.eventName = marketCatalogue?.event?.name;
        bookmaker.competition = marketCatalogue.competition;
        bookmaker.descriptionPrefix = "Bookmaker";
        bookmaker.betAllow = 1;
        bookmaker.isActive = 1;
        bookmaker.type = BookmakerType.MATCH_ODDS;
        bookmaker.eventType = marketCatalogue?.eventType;
        bookmaker.bettingType = "ODDS";
        bookmaker.status = BookmakerStaus.OPEN;
        if (bmConfig?.maxBetSize && bmConfig?.maxBetSize > 0) bookmaker.maxBet = bmConfig.maxBetSize;
        if (bmConfig?.minBetSize && bmConfig?.minBetSize > 0) bookmaker.maxBet = bmConfig.minBetSize;
        bookmaker.offPlayMaxBet = 25000;
        bookmaker.isOtherRateActive = 0;
        bookmaker.providerId = "0"
        bookmaker.serviceId = serviceId;
        bookmaker.runners = marketBook.runners
            .map((marketbookRunner, i) => {
                const marketRunner = marketCatalogue?.runners?.find(
                    mr => mr.selectionId === marketbookRunner.selectionId
                );
                return marketRunner
                    ? BookmakerRunner.mapFromMarketCatalogueRunner(i + 1, marketRunner, marketbookRunner, bookmaker.eventType.id)
                    : null;
            })
            .filter(Boolean);


        return bookmaker;
    }
}


export enum BookmakerType {
    MATCH_ODDS = 'MATCH_ODDS',
    TO_WIN_THE_TOSS = 'TO_WIN_THE_TOSS',
    EXTRA_BOOKMAKER = 'EXTRA_BOOKMAKER'
}

export enum BookmakerOddType {
    DIGIT = 'DIGIT',
    ODDS = 'ODDS'
}


export enum BookmakerStaus {
    OPEN = "OPEN",
    BALL_RUNNING = "BALL_RUNNING",
    CLOSED = "CLOSED",
    SUSPENDED = "SUSPENDED",
    REMOVED = "REMOVED"
}



const ReverseMarketStatusMap: Record<number, BookmakerStaus> = {
    1: BookmakerStaus.BALL_RUNNING,
    2: BookmakerStaus.OPEN,
    3: BookmakerStaus.SUSPENDED,
    4: BookmakerStaus.CLOSED
};

export function getMarketUpdateStatus(status: number): BookmakerStaus {
    const statusValue = ReverseMarketStatusMap[status];

    if (!statusValue) {
        return BookmakerStaus.OPEN
    }

    return statusValue;
}


const ReverseMarketRunnerStatusMap: Record<number, BookmakerRunnerStaus> = {
    1: BookmakerRunnerStaus.BALL_RUNNING,
    2: BookmakerRunnerStaus.ACTIVE,
    3: BookmakerRunnerStaus.SUSPENDED,
    4: BookmakerRunnerStaus.CLOSED
};

export function getMarketRunnerUpdateStatus(status: number): BookmakerRunnerStaus {
    const statusValue = ReverseMarketRunnerStatusMap[status];

    if (!statusValue) {
        return BookmakerRunnerStaus.ACTIVE
    }

    return statusValue;
}




