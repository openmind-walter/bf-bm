import { Module } from '@nestjs/common';
import { CacheModule } from 'src/cache/cache.module';
import { LoggerService } from 'src/common/logger.service';
import { BetfairMarketService } from './betfair.market.service';
import { BookmakerService } from './bookmaker.service';
import { BMConfigService } from './bm.config.service';
import { FeedModule } from 'src/feed/feed.module';
import { SettlementService } from './settlement.service';
import { MarketSettlementQueueService } from './market.settlement.queue.service';

@Module({
    imports: [CacheModule, FeedModule],
    providers: [LoggerService, BMConfigService, BetfairMarketService, BookmakerService, SettlementService, MarketSettlementQueueService]
})
export class BfBookmakerModule { }
