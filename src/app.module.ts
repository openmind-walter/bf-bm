import { Module } from '@nestjs/common';
import { AppController } from './app.controller';
import { ConfigModule } from '@nestjs/config';
import configuration from './config';
import { BfBookmakerModule } from './bf-bm/bf-bookmaker.module';

@Module({
  imports: [
    ConfigModule.forRoot({ isGlobal: true, load: [configuration] }),
    BfBookmakerModule
  ],
  controllers: [AppController],
})
export class AppModule { }
