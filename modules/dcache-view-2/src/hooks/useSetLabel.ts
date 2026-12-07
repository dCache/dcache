import { useMutation, useQueryClient } from '@tanstack/react-query';
import { setLabel } from '../api/namespace.ts';
import { useAuthStore } from '../store/authStore.ts';

/** Mutation to add a label; reloads ['metadata', path] and ['labels', path] on success. */
export function useSetLabel() {
    const queryClient = useQueryClient();
    const upauth = useAuthStore(state => state.upauth);

    return useMutation({
        mutationFn: ({ path, label }: { path: string; label: string }) =>
            setLabel({ path, upauth: upauth ? `Basic ${upauth}` : undefined }, label),
        onSuccess: (_data, variables) => Promise.all([
            queryClient.invalidateQueries({ queryKey: ['metadata', variables.path] }),
            queryClient.invalidateQueries({ queryKey: ['labels', variables.path] })
        ])
    });
}
