import { Module } from '@nestjs/common';
import { AuthService } from './auth.service';
import { FeedService } from './feed.service';
import { LoggerService } from 'src/common/logger.service';



@Module({
    imports: [],
    providers: [AuthService, FeedService, LoggerService],
    exports: [FeedService]
})
export class FeedModule { }
