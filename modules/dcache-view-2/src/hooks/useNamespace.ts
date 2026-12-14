import {
    useInfiniteQuery,
    useQuery,
    type UseInfiniteQueryResult,
    type UseQueryResult,
    useQueryClient, useMutation
} from '@tanstack/react-query'
import type {FileAttributes, NameSpaceRequest} from "../types/types.ts";
import {fileAttributes, lsPage, rm} from '../api/namespace.ts'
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

/** Mutation to delete a file or empty directory; reloads the parent's ['directory-listing'] on success. */
export function useRemoveFile() {
    const queryClient = useQueryClient();
    const upauth = useAuthStore(state => state.upauth);

    return useMutation({
        mutationFn: (path: string) => rm({ path, upauth: upauth ? `Basic ${upauth}` : undefined }),
        onSuccess: (_data, path) => {
            queryClient.removeQueries({ queryKey: ['metadata', path] });
            const parent = path.slice(0, path.lastIndexOf('/')) || '/';
            return queryClient.invalidateQueries({ queryKey: ['directory-listing', parent] });
        }
    });
}