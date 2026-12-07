export interface FileAttributes {
    pnfsId: string;
    fileName?: string;
    fileType: 'REGULAR' | 'DIR' | 'LINK' | 'SPECIAL';
    size: number | null;
    creationTime: number | null;
    modificationTime: number | null;
    accessTime: number | null;
    changeTime: number | null;
    owner: number | null;
    group: number | null;
    mode: number | null;
    accessLatency: 'ONLINE' | 'NEARLINE' | null;
    retentionPolicy: 'CUSTODIAL' | 'OUTPUT' | 'REPLICA' | null;
    checksums: { type: string; value: string }[] | null;
    nlink: number | null;
    storageClass: string | null;
    cacheClass: string | null;
    hsm: string | null;
    xattrs: Record<string, string> | null;
    labels: string[] | null;
    qosPolicy: string | null;
    qosState: number | null;
    /** Where the file is now (disk, tape, disk+tape, volatile). Only returned with ?qos=true. */
    currentQos?: string;
    /** Where the file is moving to. Only set while it is in transition. */
    targetQos?: string;
    locations: string[] | null;
    children?: FileAttributes[];
}

export interface User {
    status: 'ANONYMOUS' | 'AUTHENTICATED';
    uid: number | null;
    gids: number[] | null;
    roles: string[] | null;
    unassertedRoles: string[] | null;
    home: string | null;
    root: string | null;
    username: string | null;
    email: string[] | null;
}

export interface FileContentRequest {
    url: string;
    mime: string;
    upauth?: string;
}

export interface FileContent {
    data : Blob | unknown;
}

export interface NameSpaceRequest {
    pnfsId?: string;
    path?: string;
    upauth?: string;
    metadataRequest?: FileMetadataRequest;
}

export interface FileMetadataRequest {
    scope: 'partial' | 'full';
    limit: number | 'max';
    offset: number;
}

export interface IdP {
    name: string;
    clientId: string;
    authEndPoint: string;
    authEndPointExtra?: string;
    callBackPath: string;
}

export interface ViewConfig {
    'dcache-view.endpoints.webapi': string;
    'dcache-view.endpoints.webdav'?: string;
    'dcache-view.oidc-provider-name-list': string;
    'dcache-view.oidc-client-id-list': string;
    'dcache-view.oidc-authz-endpoint-list': string;
    'dcache-view.oidc-authz-endpoint-extra'?: string;
    'dcache-view.oidc-callback-path': string;
    [key: string]: string | undefined;
}

export interface QosRequest {
    path: string;
    upauth?: string;
}
