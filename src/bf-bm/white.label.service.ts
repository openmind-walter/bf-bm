import { Injectable, OnModuleInit } from '@nestjs/common';
import { LoggerService } from 'src/common/logger.service';
import axios from 'axios';
import { ConfigService } from '@nestjs/config';
import { WhiteLabel } from './model/whiteLabel';
import { Client } from 'pg';
import { Subject } from 'rxjs';


@Injectable()
export class WhiteLabelService implements OnModuleInit {

    private activeWhiteLabels: WhiteLabel[] = [];
    private client: Client;
    private newWhiteLabels$ = new Subject<number[]>();
    constructor(
        private logger: LoggerService,
        private configService: ConfigService,
    ) { }

    async onModuleInit() {
        await this.fetchActiveWhiteLabels();
    }


    async trackBMfacnyConfigChange() {
        try {
            this.client = new Client({
                connectionString: process.env.POSTGRES_URL
            });
            await this.client.connect();

            this.client.on('notification', async (msg) => {

                if (msg.channel === 'wl_changes') {
                    this.logger.info(" on DB white label update", WhiteLabelService.name)
                    this.fetchActiveWhiteLabels().catch((err) =>
                        this.logger.error(`Failed to fetch active white labels: ${err.message}`, WhiteLabelService.name)
                    );
                }

            });
            await this.client.query('LISTEN wl_changes');

        } catch (err) {
            this.logger.error(` subscribe placebet databse notification : can't connect  to database`, WhiteLabelService.name);
            process.exit(1);
        }

    }

    private async fetchActiveWhiteLabels() {
        try {
            const response = await axios.get(`${this.configService.get('API_SERVER_URL')}/v1/api/white_label/active`);
            const activeWhiteLabelsUpdate = response?.data?.result?.length ? response?.data?.result as WhiteLabel[] : [];
            this.checkWhiteLabelUpdate(this.activeWhiteLabels, activeWhiteLabelsUpdate)
            this.activeWhiteLabels = activeWhiteLabelsUpdate;
            this.logger.info(`active White label updated:  ${JSON.stringify(this.activeWhiteLabels)}`, WhiteLabelService.name)

        } catch (error) {
            this.logger.error(`Error fetching active white labels: ${error.message}`, WhiteLabelService.name);
        }
    }
    getActiveWhiteLabelsId(): number[] {
        return this.activeWhiteLabels?.map(wl => wl.ID);
    }

    private checkWhiteLabelUpdate(oldWhiteLabels: WhiteLabel[], newWhiteLabels: WhiteLabel[]) {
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

}
