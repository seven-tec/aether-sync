import { useSyncExternalStore } from 'react';

/**
 * useAetherState - React hook to subscribe to an AetherClient state reactively.
 * Leverages React 18/19 useSyncExternalStore for subscription and snapshotting.
 * 
 * @param {AetherClient} client The AetherClient instance.
 * @returns {Object} The current active database state from the AetherEngine.
 */
export function useAetherState(client) {
  return useSyncExternalStore(
    (callback) => client.subscribe(callback),
    () => client.getState(),
    // Fallback snapshot for SSR (Server-Side Rendering) compatibility
    () => ({})
  );
}
