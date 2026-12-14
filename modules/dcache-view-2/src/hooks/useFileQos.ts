import { useQuery } from '@tanstack/react-query';
import { getFileQos } from '../api/qos.ts';
import { useAuthStore } from '../store/authStore.ts';

/** Query for the QoS of a file (key ['qos', path]). */
export function useFileQos(path: string) {
    const upauth = useAuthStore(state => state.upauth);

    return useQuery({
        queryKey: ['qos', path],
        queryFn: () => getFileQos({ path, upauth: upauth ? `Basic ${upauth}` : undefined })
    });
}
