export interface BookmakerFancyConfigUpdate {
    id: number;
    old_max_bet_size?: number;
    new_max_bet_size?: number;
    old_min_bet_size?: number;
    new_min_bet_size?: number;
    type?: ConfigType;
}
export enum ConfigType {
    AUTO_BF = 'AUTO_BF',
    SB = 'SB'
}


export interface BMConfig {
    minBetSize?: number;
    maxBetSize?: number;
}

export interface BookmakerFancyConfig {
    ID: number
    MIN_BET_SIZE: never;
    MAX_BET_SIZE: number;
  }