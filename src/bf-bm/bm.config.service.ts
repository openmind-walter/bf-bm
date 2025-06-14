import { Injectable, OnModuleInit } from '@nestjs/common';
import { LoggerService } from 'src/common/logger.service';
import axios from 'axios';
import { ConfigService } from '@nestjs/config';
import { defulatWhitelLabel, WhiteLabel, WhiteLabelUpdate } from './model/whiteLabel';
import { Client } from 'pg';
import { Subject } from 'rxjs'
import { BmFancyConfig, BookmakerFancyConfig, BookmakerFancyConfigUpdate, ConfigType } from './model/bmConfig';


@Injectable()
export class BMConfigService implements OnModuleInit {

    private activeWhiteLabels: WhiteLabel[] = [];
    private client: Client;
    private newWhiteLabels$ = new Subject<WhiteLabel>();
    private bmConfigs$ = new Subject<BmFancyConfig>();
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
                    const payloadObject = JSON.parse(msg?.payload)?.wl_changes as WhiteLabelUpdate;
                    this.logger.info(`on DB white label update  ${JSON.stringify(payloadObject)}`, BMConfigService.name)
                    this.checkWhiteLabelUpdate(payloadObject);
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
            this.activeWhiteLabels = [defulatWhitelLabel]
            const response = await axios.get(`${this.configService.get('API_SERVER_URL')}/v1/api/white_label/active`);
            const activeWhiteLabelsUpdate = response?.data?.result?.length ? response?.data?.result as WhiteLabel[] : [];
            // this.checkWhiteLabelUpdate(this.activeWhiteLabels, activeWhiteLabelsUpdate)
            this.activeWhiteLabels = [...this.activeWhiteLabels, ...activeWhiteLabelsUpdate];
            this.logger.info(`active White label updated:  ${JSON.stringify(this.activeWhiteLabels)}`, BMConfigService.name)

        } catch (error) {
            this.logger.error(`Error fetching active white labels: ${error.message}`, BMConfigService.name);
        }
    }
    async getActiveWhiteLabelsId(filterActive?: boolean): Promise<WhiteLabel[]> {
        await this.isWLConfigInitialized;
        return filterActive ? this.activeWhiteLabels.filter(wl => wl.ENABLE_AUTO_BOOKMAKER) : this.activeWhiteLabels;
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
    private checkWhiteLabelUpdate(newWhiteLabel: WhiteLabelUpdate) {

        const newBM = {
            ID: newWhiteLabel.id, DOMAIN_NAME: newWhiteLabel.domain_name,
            ENABLE_AUTO_BOOKMAKER: !newWhiteLabel.status ? false : newWhiteLabel.enable_auto_bookmaker
        };
        const existingIndex = this.activeWhiteLabels.findIndex(
            (wl) => wl.ID == newWhiteLabel.id
        );

        if (!newWhiteLabel.status && existingIndex !== -1)
            this.activeWhiteLabels.splice(existingIndex, 1);

        if (newWhiteLabel.enable_auto_bookmaker) {
            if (existingIndex != -1) {
                // Replace the existing item
                this.activeWhiteLabels[existingIndex] = newBM;
            } else {
                // Add newWhiteLabel if not already present
                this.activeWhiteLabels.push(newBM);
            }
        } else {
            // Remove if found and ENABLE_AUTO_BOOKMAKER is false
            if (existingIndex != -1) {
                this.activeWhiteLabels.splice(existingIndex, 1);
            }
        }

        this.newWhiteLabels$.next(newBM);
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
        this.bmConfigs$.next(updateConfig);

    }

    getBmConfigUpdate() {
        return this.bmConfigs$.asObservable();
    }
    async getBMConfig() {
        await this.isBMConfigInitialized;
        return this.bmFancyConfigs;
    }

}
