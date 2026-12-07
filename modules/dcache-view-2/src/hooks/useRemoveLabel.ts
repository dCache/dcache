import { useMutation, useQueryClient } from '@tanstack/react-query';
import { removeLabel } from '../api/namespace.ts';
import { useAuthStore } from '../store/authStore.ts';

/** Mutation to remove a label; reloads ['metadata', path] and ['labels', path] on success. */
export function useRemoveLabel() {
    const queryClient = useQueryClient();
    const upauth = useAuthStore(state => state.upauth);

    return useMutation({
        mutationFn: ({ path, label }: { path: string; label: string }) =>
            removeLabel({ path, upauth: upauth ? `Basic ${upauth}` : undefined }, label),
        onSuccess: (_data, variables) => Promise.all([
            queryClient.invalidateQueries({ queryKey: ['metadata', variables.path] }),
            queryClient.invalidateQueries({ queryKey: ['labels', variables.path] })
        ])
    });
}
