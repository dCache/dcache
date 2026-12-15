import {
    useInfiniteQuery,
    useQuery,
    type UseInfiniteQueryResult,
    type UseQueryResult,
    useQueryClient, useMutation
} from '@tanstack/react-query'
import type {FileAttributes, NameSpaceRequest} from "../types/types.ts";
import {fileAttributes, lsPage, mkdir, mv, rename, rm} from '../api/namespace.ts'
import {buildHeaders} from '../api/util.ts'
import {useAuthStore} from "../store/authStore.ts";

const PAGE_SIZE = 100;

export function useMetadata(request: NameSpaceRequest): UseQueryResult<FileAttributes, Error> {
    return useQuery({
        queryKey: ['metadata', request.pnfsId ?? request.path],
        queryFn: () => fileAttributes(request, buildHeaders(request.upauth))
    })
}

export function useDirectoryListing(request: NameSpaceRequest): UseInfiniteQueryResult<FileAttributes[], Error> {
    return useInfiniteQuery({
        queryKey: ['directory-listing', request.path],
        queryFn: ({pageParam}) => lsPage({
            ...request,
            metadataRequest: {scope: 'partial', offset: pageParam, limit: PAGE_SIZE}
        }),
        initialPageParam: 0,
        // a short page means the directory has no more children
        getNextPageParam: (lastPage, allPages) =>
            lastPage.length < PAGE_SIZE ? undefined : allPages.length * PAGE_SIZE,
        select: (data) => data.pages.flat() // all loaded pages as one FileAttributes[]
    });
}

export function useDelete() {
    const queryClient = useQueryClient();
    const upauth = useAuthStore(state => state.upauth);

    return useMutation({
        mutationFn: (path: string) =>
            rm({ path, upauth: upauth ? `Basic ${upauth}` : undefined }),
        onSuccess: (_data, path) => {
            const parent = path.slice(0, path.lastIndexOf('/')) || '/';
            queryClient.removeQueries({ queryKey: ['metadata', path] });
            return queryClient.invalidateQueries({ queryKey: ['directory-listing', parent] });
        }
    });
}

export function useMkdir() {
    const queryClient = useQueryClient();
    const upauth = useAuthStore(state => state.upauth);

    return useMutation({
        mutationFn: ({ parent, name }: { parent: string; name: string }) =>
            mkdir({ path: parent, upauth: upauth ? `Basic ${upauth}` : undefined }, name),
        onSuccess: (_data, variables) =>
            queryClient.invalidateQueries({ queryKey: ['directory-listing', variables.parent] })
    });
}

export function useMove() {
    const queryClient = useQueryClient();
    const upauth = useAuthStore(state => state.upauth);

    return useMutation({
        mutationFn: ({ path, destination }: { path: string; destination: string }) =>
            mv({ path, upauth: upauth ? `Basic ${upauth}` : undefined }, destination),
        onSuccess: (_data, variables) => {
            const sourceParent = variables.path.slice(0, variables.path.lastIndexOf('/')) || '/';
            const destinationParent = variables.destination.slice(0, variables.destination.lastIndexOf('/')) || '/';
            queryClient.removeQueries({ queryKey: ['metadata', variables.path] });
            return Promise.all([
                queryClient.invalidateQueries({ queryKey: ['directory-listing', sourceParent] }),
                queryClient.invalidateQueries({ queryKey: ['directory-listing', destinationParent] })
            ]);
        }
    });
}

export function useRename() {
    const queryClient = useQueryClient();
    const upauth = useAuthStore(state => state.upauth);

    return useMutation({
        mutationFn: ({ path, newName }: { path: string; newName: string }) =>
            rename({ path, upauth: upauth ? `Basic ${upauth}` : undefined }, newName),
        onSuccess: (_data, variables) => {
            const parent = variables.path.slice(0, variables.path.lastIndexOf('/')) || '/';
            queryClient.removeQueries({ queryKey: ['metadata', variables.path] });
            return queryClient.invalidateQueries({ queryKey: ['directory-listing', parent] });
        }
    });
}