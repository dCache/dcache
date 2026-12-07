import { useMutation, useQueryClient } from '@tanstack/react-query';
import { rm } from '../api/namespace.ts';
import { useAuthStore } from '../store/authStore.ts';

/** Mutation to delete a file or an empty directory; reloads the parent folder's listing on success. */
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
