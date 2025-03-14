import { MarketCatalogue } from "./marketCatalogue";


export class PriceSize {
    price: number;
    size: number;
}



export enum MarketStatus {
    INACTIVE = 'INACTIVE',
    OPEN = 'OPEN',
    SUSPENDED = 'SUSPENDED',
    CLOSED = 'CLOSED'
}

export enum RunnerStatus {
    ACTIVE = 'ACTIVE',
    WINNER = 'WINNER',
    LOSER = 'LOSER',
    REMOVED_VACANT = 'REMOVED_VACANT',
    REMOVED = 'REMOVED',
    HIDDEN = 'HIDDEN'
}



export class MarketboolRunner {
    selectionId: number;
    handicap: number;
    status: RunnerStatus;
    totalMatched: number;
    ex: {
        availableToBack: PriceSize[];
        availableToLay: PriceSize[];
        tradedVolume: PriceSize[];
    }
}

export class MarketBook {
    marketId: string;
    isMarketDataDelayed: boolean;
    status: MarketStatus;
    betDelay: number;
    bspReconciled: boolean;
    complete: boolean;
    inplay: boolean;
    numberOfWinners: number;
    numberOfRunners: number;
    numberOfActiveRunners: number;
    totalMatched: number;
    totalAvailable: number;
    crossMatching: boolean;
    runnersVoidable: boolean;
    version: number;
    runners: MarketboolRunner[];

}





