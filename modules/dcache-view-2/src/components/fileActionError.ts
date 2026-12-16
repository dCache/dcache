/** Message shown when an action on `name` failed. */
export function fileActionError(verb: 'delete', name: string, error: unknown): string {
    const message = error instanceof Error ? error.message : String(error);
    // the api functions throw "status: statusText - detail"
    const status = Number.parseInt(message, 10);
    if (status === 401 || status === 403) {
        return `You don't have permission to ${verb} ${name}.`;
    }
    return `Couldn't ${verb} ${name}. ${message}`;
}
