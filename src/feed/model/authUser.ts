export interface AuthUser {
    access_token: string;
    refresh_token: string;
    user_fields: UserFields;
}

export interface UserFields {
    CURRENCY: string;
    DOMAIN_ID: string;
    DOMAIN_NAME: string;
    EMAIL: string;
    ID: string;
    IS_ACTIVE: string;
    IS_BLOCKED: string;
    LANGUAGE: string;
    NAME: string;
    PARENT_ID: string;
    PERMISSIONS: string;
    ROLES: string;
    USER_BETSLIP: string;
    WHITE_LABEL_BET_SLIP: string;
}
