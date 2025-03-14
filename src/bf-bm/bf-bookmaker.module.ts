import { Module } from '@nestjs/common';
import { CacheModule } from 'src/cache/cache.module';
import { LoggerService } from 'src/common/logger.service';
import { BetfairMarketService } from './betfair.market.service';
import { BookmakerService } from './bookmaker.service';
import { WhiteLabelService } from './white.label.service';
import { FeedModule } from 'src/feed/feed.module';

@Module({
    imports: [CacheModule, FeedModule],
    providers: [LoggerService, WhiteLabelService, BetfairMarketService, BookmakerService]
})
export class BfBookmakerModule { }
