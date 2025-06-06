

export interface WhiteLabel {
    ID: number,
    DOMAIN_NAME: string;
    ENABLE_AUTO_BOOKMAKER: boolean
}

export interface BookmakerWLDto {
    domain_name: string;
    active_bookmakers: string[];
    inactive_bookmakers: string[];
}

export interface BookmakerWLDto {
    domain_name: string;
    active_bookmakers: string[];
    inactive_bookmakers: string[];
}

export interface WhiteLabelUpdate {
    id: number,
    domain_name: string;
    status: boolean;
    enable_auto_bookmaker: boolean
}



export interface BookmakerWL {
    DOMAIN_NAME: string;
    ACTIVE_BOOKMAKERS: string;
    INACTIVE_BOOKMAKERS: string
}

export const defulatWhitelLabel = {
    ID: 0,
    DOMAIN_NAME: '',
    ENABLE_AUTO_BOOKMAKER: true
} as WhiteLabel