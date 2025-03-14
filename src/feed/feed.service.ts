
import { AuthService } from './auth.service';
import { Injectable, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { LoggerService } from 'src/common/logger.service';
import { WebSocketSubject, webSocket } from "rxjs/webSocket";
import { BehaviorSubject, throwError, timer } from 'rxjs';
import * as operators from 'rxjs/operators';
import * as WebSocket from 'ws';
import { MarketUpdate } from 'src/common/model/marketUpdate';

@Injectable()
export class FeedService implements OnModuleInit, OnModuleDestroy {
    private webSocket$: WebSocketSubject<any> | null = null;
    private reconnectAttempts = 0;
    private readonly maxReconnectAttempts = 5;
    private readonly reconnectInterval = 5000;
    private isReconnecting = false;
    private marketUpdate$ = new BehaviorSubject<MarketUpdate>(null);

    constructor(private authService: AuthService, private logger: LoggerService) { }

    onModuleInit() {
        this.initializeFeed();
    }

    private async initializeFeed() {
        try {
            await this.authService.initializeAuth();
            this.connectToFeed();
        } catch (error) {
            this.logger.error(`❌ Unable to initialize Feed ${error}`, FeedService.name);
        }
    }

    onModuleDestroy() {
        this.closeConnection();
    }

    private connectToFeed() {
        if (!this.authService.getFeedURL()) {
            return throwError(() => new Error("❌ WebSocket URL not found. Make sure to register first."));
        }

        this.logger.info('🔄 Connecting to WebSocket...', FeedService.name);

        this.webSocket$ = webSocket({
            url: this.authService.getFeedURL(),
            WebSocketCtor: class WebSocketWithCredentials extends WebSocket {
                constructor(url: string, protocols?: string | string[]) {
                    super(url, protocols);
                    Object.defineProperty(this, 'withCredentials', { value: true });
                }
            } as any,
            openObserver: {
                next: () => {
                    this.logger.info("🟢 WebSocket connection established", FeedService.name);
                    this.subscribeToFeed(["bf_1.240655322", "bf_1.240655320", "bf_1.240655318", "bf_1.240727618"]);
                    this.reconnectAttempts = 0;
                    this.isReconnecting = false;
                },
            },
            closeObserver: {
                next: () => {
                    this.logger.info("🔴 WebSocket connection closed", FeedService.name);
                    this.handleReconnect();
                },
            },
            deserializer: (msg) => {
                // this.logger.info("📥 Received:", FeedService.name);
                return JSON.parse(msg.data);
            },
            serializer: (msg) => JSON.stringify(msg),
        });

        this.webSocket$.pipe(
            operators.retryWhen(errors => errors.pipe(
                operators.delayWhen(() => timer(this.reconnectInterval)),
                operators.catchError(error => {
                    this.logger.error("❌ WebSocket encountered an error:", FeedService.name);
                    return throwError(() => error);
                })
            ))
        ).subscribe({
            next: (msg) => {
                if (msg?.id) {
                    this.marketUpdate$.next(msg as MarketUpdate);
                }
    
            },
            error: (err) => {
                this.logger.error("❌ WebSocket error:", FeedService.name);
                this.handleReconnect();
            },
            complete: () => this.logger.info("⚠️ WebSocket connection completed", FeedService.name),
        });

        // Send periodic keep-alive messages (Ping)
        setInterval(() => this.sendPing(), 10000);
    }

    private handleReconnect() {
        if (this.isReconnecting || this.reconnectAttempts >= this.maxReconnectAttempts) {
            this.logger.info("⏳ Max reconnect attempts reached, not trying again.", FeedService.name);
            return;
        }

        this.isReconnecting = true;
        this.reconnectAttempts++;
        this.logger.info(`🔄 Reconnecting... Attempt ${this.reconnectAttempts}/${this.maxReconnectAttempts}`, FeedService.name);

        setTimeout(() => {
            this.connectToFeed();
        }, this.reconnectInterval);
    }

    private closeConnection() {
        if (this.webSocket$) {
            this.webSocket$.unsubscribe();
            this.logger.info('🔌 WebSocket connection closed', FeedService.name);
            this.webSocket$ = null;
        }
    }

    private sendPing(): void {
        if (this.webSocket$) {
            try {
                this.webSocket$.next("ping");
            } catch (error) {
                this.logger.error("❌ Failed to send ping", FeedService.name);
                this.handleReconnect();
            }
        }
    }

    subscribeToFeed(topics: string[]) {
        if (this.webSocket$) {
            this.webSocket$.next({ topics });
        } else {
            this.logger.info("⚠️ Cannot subscribe, WebSocket connection is not established.", FeedService.name);
        }
    }

    getMarketUpdate() {
        return this.marketUpdate$.asObservable();
    }
}

