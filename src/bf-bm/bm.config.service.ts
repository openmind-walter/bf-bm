import { Injectable, OnModuleInit } from '@nestjs/common';
import { LoggerService } from 'src/common/logger.service';
import axios from 'axios';
import { ConfigService } from '@nestjs/config';
import { WhiteLabel } from './model/whiteLabel';
import { Client } from 'pg';
import { Subject } from 'rxjs';
import { BmFancyConfig, BookmakerFancyConfig, BookmakerFancyConfigUpdate, ConfigType } from './model/bmConfig';


@Injectable()
export class BMConfigService implements OnModuleInit {

    private activeWhiteLabels: WhiteLabel[] = [];
    private client: Client;
    private newWhiteLabels$ = new Subject<number[]>();
    private bmConfigs$ = new Subject<BmFancyConfig[]>();
    private isBMConfigInitialized: Promise<void>;
    private isWLConfigInitialized: Promise<void>;
    private bmFancyConfigs: BmFancyConfig[]
    constructor(
        private logger: LoggerService,
        private configService: ConfigService,
    ) { }

    async onModuleInit() {
        this.isBMConfigInitialized = this.getbookmakerFancyConfig();
        this.isWLConfigInitialized = this.fetchActiveWhiteLabels();
        this.trackBMfacnyConfigChange();
    }


    async trackBMfacnyConfigChange() {
        try {
            this.client = new Client({
                connectionString: process.env.POSTGRES_URL
            });
            await this.client.connect();

            this.client.on('notification', async (msg) => {

                if (msg.channel == 'wl_changes') {
                    this.logger.info(" on DB white label update", BMConfigService.name)
                    this.fetchActiveWhiteLabels().catch((err) =>
                        this.logger.error(`Failed to fetch active white labels: ${err.message}`, BMConfigService.name)
                    );
                }

                if (msg.channel == 'bookmaker_fancy_config_update') {
                    const payloadObject = JSON.parse(msg?.payload) as BookmakerFancyConfigUpdate;
                    if (payloadObject.type == ConfigType.AUTO_BM) {
                        this.updateBookmakerFancyConfig(payloadObject)
                        this.logger.info(`bookmaker_fancy_config_update: ${JSON.stringify(payloadObject)}`, BMConfigService.name);
                    }
                }

            });
            await this.client.query('LISTEN wl_changes');
            await this.client.query('LISTEN bookmaker_fancy_config_update');
        } catch (err) {
            this.logger.error(` subscribe placebet databse notification : can't connect  to database`, BMConfigService.name);
            process.exit(1);
        }

    }

    private async fetchActiveWhiteLabels() {
        try {
            const response = await axios.get(`${this.configService.get('API_SERVER_URL')}/v1/api/white_label/active`);
            const activeWhiteLabelsUpdate = response?.data?.result?.length ? response?.data?.result as WhiteLabel[] : [];
            this.checkWhiteLabelUpdate(this.activeWhiteLabels, activeWhiteLabelsUpdate)
            this.activeWhiteLabels = activeWhiteLabelsUpdate;
            this.logger.info(`active White label updated:  ${JSON.stringify(this.activeWhiteLabels)}`, BMConfigService.name)

        } catch (error) {
            this.logger.error(`Error fetching active white labels: ${error.message}`, BMConfigService.name);
        }
    }
    async getActiveWhiteLabelsId(): Promise<number[]> {
        await this.isWLConfigInitialized;
        return this.activeWhiteLabels?.map(wl => wl.ID);
    }

    async getbookmakerFancyConfig() {
        try {
            const url = `${process.env.API_SERVER_URL}/v1/api/bookmaker_fancy_config/auto_bm`
            const response = await axios.get(url);
            if (response.data?.result?.length > 0) {
                const configs = response.data?.result as BookmakerFancyConfig[];
                this.logger.info(`getbookmakerFancyConfig ${JSON.stringify(configs ?? [])} `, BMConfigService.name);
                this.setBookmakerFancyConfig(configs);
                this.logger.info(`bookmakerFancyConfig min  max value updated ${JSON.stringify(configs ?? [])} `, BMConfigService.name);
            }
        } catch (err) {
            this.logger.error(`getbookmakerFancyConfig: ${err.message}`, BMConfigService.name);
        }
    }
    private checkWhiteLabelUpdate(oldWhiteLabels: WhiteLabel[], newWhiteLabels: WhiteLabel[]) {
        if (oldWhiteLabels?.length == 0) return
        const oldIDs = new Set(oldWhiteLabels.map(wl => wl.ID));
        const newIDs = newWhiteLabels
            .filter(wl => !oldIDs.has(wl.ID))
            .map(wl => wl.ID);
        if (newIDs.length > 0) {
            this.newWhiteLabels$.next(newIDs);
        }
    }
    getNewWhiteLabelUpdate() {
        return this.newWhiteLabels$.asObservable();
    }
    private setBookmakerFancyConfig(configs: BookmakerFancyConfig[]): void {
        this.bmFancyConfigs = configs.map(config => {
            return {
                id: config.ID,
                minBetSize: config?.MIN_BET_SIZE !== null && config?.MIN_BET_SIZE !== undefined ? Number(config?.MIN_BET_SIZE) : null,
                maxBetSize: config?.MAX_BET_SIZE !== null && config?.MAX_BET_SIZE !== undefined ? Number(config?.MAX_BET_SIZE) : null,
                type: config.TYPE,
                whiteLabelId: config?.WHITE_LABEL_ID

            }
        })
        this.bmConfigs$.next(this.bmFancyConfigs);
    }

    private updateBookmakerFancyConfig(config: BookmakerFancyConfigUpdate): void {
        if (!config) return;
        const updateConfig = {
            id: config.id,
            minBetSize: config?.new_min_bet_size !== null && config?.new_min_bet_size !== undefined ? Number(config?.new_min_bet_size) : null,
            maxBetSize: config?.new_max_bet_size !== null && config?.new_max_bet_size !== undefined ? Number(config?.new_max_bet_size) : null,
            type: config.type,
            whiteLabelId: config?.white_label_id
        } as BmFancyConfig;

        if (this.bmFancyConfigs.find(c => c.id == updateConfig.id)) {
            this.bmFancyConfigs = this.bmFancyConfigs.map(c => c.id === updateConfig.id ? updateConfig : c);
        } else {
            this.bmFancyConfigs.push(updateConfig);
        }
        this.bmConfigs$.next(this.bmFancyConfigs);

    }

    getBmConfigUpdate() {
        return this.bmConfigs$.asObservable();
    }
    async getBMConfig() {
        await this.isBMConfigInitialized;
        return this.bmFancyConfigs;
    }

}
