import { Injectable, OnModuleInit } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import axios from 'axios';
import { LoggerService } from 'src/common/logger.service';
import { AuthUser } from './model/authUser';

@Injectable()
export class AuthService {

    private access_token: string;
    private refresh_token: string;
    private feedUrl: string;
    private userId: string
    private isAccess_tokenInitialized: Promise<void>;
    constructor(private logger: LoggerService, private configService: ConfigService) { }


    initializeAuth() {
        this.isAccess_tokenInitialized = this.login().then(() => this.getFeedUrl());
        return this.isAccess_tokenInitialized;
    }
    private async login() {
        if (!this.configService.get('API_URL')) {
            this.logger.error(`API_URL  not found exiting service ... `, AuthService.name);
            process.exit(1);
        }
        const USERNAME = this.configService.get('accountUsername'),
            PASSWORD = this.configService.get('accountPassword'),
            COUNTRY_CODE = 'ET';
        const errLog = `unable  to login to  account username  ${USERNAME} , password ${PASSWORD} , exiting service ...`
        try {
            const URL = `${this.configService.get('API_URL')}/v1/api/auth/user_login`
            const userData = (await axios.post(URL, {
                USERNAME,
                PASSWORD,
                COUNTRY_CODE
            }))?.data as AuthUser;

            if (!userData) {
                this.logger.error(errLog, AuthService.name);
                process.exit(1);
            }
            this.access_token = userData.access_token;
            this.refresh_token = userData.refresh_token;
            this.userId = userData.user_fields.ID;
            return userData.access_token;
        }
        catch (error) {
            this.logger.error(`${errLog} ${error}`, AuthService.name);
            process.exit(1);
        }
    }

    private async getFeedUrl() {
        const URL = `${this.configService.get('FEED_SERVER_URL')}/register`;
        try {
            const registerData = (await axios.post(
                URL,
                { user_id: this.userId },
                {
                    headers: {
                        Authorization: `Bearer ${this.access_token}`,
                        "Content-Type": "application/json",
                    },
                    withCredentials: true
                }
            ))?.data as { url };
            this.feedUrl = `${this.configService.get('FEED_WS_URL')}${registerData.url}`;
            if (this.feedUrl)
                this.logger.info('successfully logged into the account and retrieved the feed URL', AuthService.name);
        } catch (error) {
            this.logger.error(`error on  get feed url  ${error} exiting service ... `, AuthService.name);
            process.exit(1);
        }

    }

    getFeedURL() {
        return this.feedUrl;
    }
    async getAccessToken() {
        await this.isAccess_tokenInitialized
        return this.access_token;
    }

}
