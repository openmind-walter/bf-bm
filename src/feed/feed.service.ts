import { AuthService } from './auth.service';
import { Injectable, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { LoggerService } from 'src/common/logger.service';
import { WebSocketSubject, webSocket } from "rxjs/webSocket";
import { BehaviorSubject, throwError, timer } from 'rxjs';
import * as operators from 'rxjs/operators';
import * as WebSocket from 'ws';
import { MarketUpdate } from 'src/common/model/marketUpdate';
import { ConfigService } from '@nestjs/config';
import axios, { AxiosInstance } from 'axios';
import * as http from 'http';
import { extractBfStreamStatusValues } from 'src/common/utlities';

@Injectable()
export class FeedService implements OnModuleInit, OnModuleDestroy {
    private webSocket$: WebSocketSubject<any> | null = null;
    private reconnectAttempts = 0;
    private readonly maxReconnectAttempts = 5;
    private readonly reconnectInterval = 5000;
    private marketUpdate$ = new BehaviorSubject<MarketUpdate>(null);
    private isFeedInitialized: Promise<void>;
    private axiosInstance: AxiosInstance;
    private subscribedTopics: Set<string> = new Set(); // Store subscribed topics



    constructor(
        private authService: AuthService,
        private logger: LoggerService, private configService: ConfigService) {
        this.axiosInstance = axios.create({
            httpAgent: new http.Agent({
                keepAlive: true,
                maxSockets: 100,
                maxFreeSockets: 50,
                timeout: 5000,
            }),
        });
    }

    onModuleInit() {
        this.initializeFeed();
    }

    private async initializeFeed() {
        try {
            this.isFeedInitialized = this.authService.initializeAuth().then(() => {
                // this.connectToFeed();
            });
            ;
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
                    this.reconnectAttempts = 0;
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

        // Re-subscribe to previously subscribed topics
        this.resubscribeToTopics();
    }

    private resubscribeToTopics() {
        if (this.subscribedTopics.size > 0) {
            this.logger.info("🔄 Re-subscribing to previous feed topics...", FeedService.name);
            this.subscribeToFeed(Array.from(this.subscribedTopics));
        }
    }

    private handleReconnect() {



        if (this.reconnectAttempts >= this.maxReconnectAttempts) {
            this.logger.info("⏳ Maximum reconnect attempts reached. Not retrying. Exiting ...", FeedService.name);
            process.exit(1);
        }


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
        if (!topics || topics.length === 0) {
            this.logger.info(" No topics provided for feed subscription", FeedService.name);
            return;
        }
        if (this.webSocket$) {
            this.webSocket$.next({ topics });
            this.subscribedTopics = new Set(topics); // Update the subscribed topics   
        } else {
            this.logger.info("⚠️ Cannot subscribe, WebSocket connection is not established.", FeedService.name);
        }
    }

    getMarketUpdate() {
        return this.marketUpdate$.asObservable();
    }

    async getMarketStatusStream(bfMarketIds: string[]) {
        try {
            await this.isFeedInitialized
            const access_token = await this.authService.getAccessToken();

            if (!access_token) {

                this.logger.error("unable  to get   access_token ", FeedService.name);
                return
            }

            const market_ids = bfMarketIds.map(m => `bf_${m}`).join(',');
            const body = {
                market_ids,
                return_snapshot: "Y",
                statuses: "2,3"
            }

            const url = `${this.configService.get('BF_FEED_URL')}/market/status`;
            const response = await this.axiosInstance.post(url, body,
                {
                    headers: {
                        Authorization: `Bearer ${access_token}`,
                        "Content-Type": "application/json",
                    },
                    withCredentials: true
                }
            );
            return (response.data?.snapshot ? extractBfStreamStatusValues(response.data?.snapshot) : []) as MarketUpdate[]
        } catch (error) {
            this.logger.error(
                `get market status stream ${error}`,
                FeedService.name,
            );
            return []
        }
    }

}


