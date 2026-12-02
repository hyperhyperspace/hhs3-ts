// Top-level facade for a single network environment. Each Mesh instance owns
// its own ConnectionPool and uses a fixed set of transports, a single
// discovery service, and a single authenticator. Create one Mesh per network
// environment (e.g. local LAN, public internet, private device sync).
//
// When listenAddresses are provided, the Mesh accepts incoming connections,
// runs topic negotiation via the mux control channel, and delegates
// authorization to per-swarm PeerAuthorizers.

import type { KeyId } from '@hyper-hyper-space/hhs3_crypto';
import type { IssueReporter } from '@hyper-hyper-space/hhs3_util';
import type { PeerDiscovery, PeerInfo } from './discovery.js';
import type { TopicId } from './discovery.js';
import type { PeerAuthenticator } from './authenticator.js';
import type { Transport, TransportProvider, NetworkAddress } from './transport.js';
import { ConnectionPool } from './connection_pool.js';
import { createSwarm, Swarm, SwarmMode, PeerAuthorizer } from './swarm.js';
import {
    decodeMessage, decodeControlPayload, MSG_TYPE_CONTROL,
    CTRL_TOPIC_INTEREST, CTRL_TOPIC_ACCEPT,
    encodeControlTopicInterest, encodeControlTopicAccept, encodeControlTopicReject,
    awaitMessage,
} from './mux.js';
import { TRACE_MESH, trace } from './trace.js';

const DEFAULT_NEGOTIATION_TIMEOUT_MS = 10_000;

export interface MeshOptions {
    transports:             TransportProvider[];
    discovery:              PeerDiscovery;
    authenticator:          PeerAuthenticator;
    localKeyId?:            KeyId;
    listenAddresses?:       NetworkAddress[];
    negotiationTimeoutMs?:  number;
    report?:                IssueReporter;
}

export class Mesh {

    readonly pool: ConnectionPool;

    private config: MeshOptions;
    private activeSwarms: Swarm[] = [];
    private closed = false;
    // closePeers() drops live connections but leaves listen sockets up so a
    // tracker leave can still be sent. New handshakes abort while it is set.
    private dropping = false;
    private readonly opening = new Set<Transport>();
    private localPeer: PeerInfo | undefined;
    private negotiationTimeoutMs: number;
    private report: IssueReporter | undefined;
    private listening: Promise<void>;
    private readonly peersListeners = new Set<() => void>();

    constructor(config: MeshOptions) {
        this.config = config;
        this.negotiationTimeoutMs = config.negotiationTimeoutMs ?? DEFAULT_NEGOTIATION_TIMEOUT_MS;
        this.report = config.report;
        this.pool = new ConnectionPool();

        if (config.localKeyId !== undefined) {
            this.localPeer = {
                keyId: config.localKeyId,
                addresses: config.listenAddresses ?? [],
            };
        }

        this.listening = this.startListening();
        this.registerPoolControlHandler();
    }

    createSwarm(
        topic: TopicId,
        opts?: { targetPeers?: number; maxPeers?: number; mode?: SwarmMode; authorizer?: PeerAuthorizer },
    ): Swarm {
        if (this.closed) throw new Error('mesh is closed');

        const innerAuth = this.config.authenticator;
        const timeoutMs = this.negotiationTimeoutMs;

        const negotiatingAuth: PeerAuthenticator = {
            authenticate: async (transport: Transport, role: 'initiator' | 'responder', expectedRemote?: KeyId) => {
                this.opening.add(transport);
                try {
                    const channel = await innerAuth.authenticate(transport, role, expectedRemote);
                    if (this.closed || this.dropping) {
                        channel.close();
                        throw new Error('mesh is closed');
                    }
                    if (role === 'initiator') {
                        // Defer to the macro-task queue so the responder's
                        // handshake microtask chain finishes and its
                        // EncryptedChannel is ready to receive.
                        await new Promise(resolve => setTimeout(resolve, 0));
                        channel.send(encodeControlTopicInterest(topic));
                        if (TRACE_MESH) trace('mesh.topic interest', { topic, role: 'initiator' });
                        const response = await awaitMessage(channel, timeoutMs);
                        const decoded = decodeMessage(response);
                        if (decoded.type !== MSG_TYPE_CONTROL) {
                            channel.close();
                            throw new Error('expected control message during topic negotiation');
                        }
                        const ctrl = decodeControlPayload(decoded.payload);
                        if (ctrl.ctrl !== CTRL_TOPIC_ACCEPT || ctrl.topic !== topic) {
                            if (TRACE_MESH) trace('mesh.topic reject', { topic, via: 'initiator' });
                            channel.close();
                            throw new Error('topic rejected by remote');
                        }
                        if (TRACE_MESH) trace('mesh.topic accept', { topic, via: 'initiator' });
                    }
                    return channel;
                } finally {
                    this.opening.delete(transport);
                }
            },
        };

        const swarm = createSwarm(
            {
                topic,
                targetPeers: opts?.targetPeers,
                maxPeers: opts?.maxPeers,
                mode: opts?.mode,
                authorizer: opts?.authorizer,
            },
            {
                pool:          this.pool,
                discovery:     this.config.discovery,
                authenticator: negotiatingAuth,
                transports:    this.config.transports,
                localPeer:     this.localPeer,
                report:        this.report,
                whenListening: this.listening,
            },
        );

        const innerDestroy = swarm.destroy;
        swarm.destroy = () => {
            innerDestroy();
            const i = this.activeSwarms.indexOf(swarm);
            if (i !== -1) this.activeSwarms.splice(i, 1);
        };

        swarm.onPeerJoin(this.firePeersChange);
        swarm.onPeerLeave(this.firePeersChange);

        this.activeSwarms.push(swarm);
        return swarm;
    }

    swarms(): Swarm[] {
        return [...this.activeSwarms];
    }

    // Calls `listener` whenever a swarm of this mesh gains or loses a peer,
    // swarms made later included. It gets no arguments: callers count again,
    // over swarms(). Returns the unsubscribe.
    onPeersChange(listener: () => void): () => void {
        this.peersListeners.add(listener);
        return () => { this.peersListeners.delete(listener); };
    }

    // A swarm calls its callbacks with no try/catch, so a listener that
    // throws must not reach it.
    private readonly firePeersChange = (): void => {
        for (const listener of [...this.peersListeners]) {
            try { listener(); } catch { /* the listener's own */ }
        }
    };

    // Close pooled peer connections and in-flight handshakes. Listen sockets
    // stay open so discovery can still reach a tracker.
    closePeers(): void {
        this.dropping = true;

        const swarms = this.activeSwarms;
        this.activeSwarms = [];
        for (const swarm of swarms) {
            swarm.destroy();
        }

        this.pool.close();

        for (const transport of this.opening) {
            try { transport.close(); } catch { /* ignore */ }
        }
        this.opening.clear();
    }

    close(): void {
        if (this.closed) return;
        this.closed = true;
        this.closePeers();

        for (const t of this.config.transports) {
            t.close();
        }
    }

    private reportMeshIssue(partial: {
        kind: string; severity: 'low' | 'moderate' | 'high';
        keyId?: string; endpoint?: string; message?: string; stack?: string;
    }): void {
        this.report?.({ source: 'mesh', ...partial });
    }

    // --- topic interest evaluation (shared by inbound + pool-reuse responders) ---

    private async evaluateTopicInterest(topic: TopicId, peerId: KeyId): Promise<Swarm | undefined> {
        const swarm = this.activeSwarms.find(s => s.topic === topic && !s.destroyed);
        if (swarm === undefined) return undefined;
        if (!(await swarm.wouldAccept(peerId))) return undefined;
        return swarm;
    }

    // --- incoming connection handling ---

    private startListening(): Promise<void> {
        const addrs = this.config.listenAddresses;
        if (addrs === undefined) return Promise.resolve();

        const pending: Promise<void>[] = [];
        for (const addr of addrs) {
            const provider = this.config.transports.find(
                t => addr.startsWith(t.scheme + '://')
            );
            if (provider === undefined) continue;
            pending.push(provider.listen(addr, (transport) => {
                this.handleIncoming(transport, addr).catch((err) => {
                    this.reportMeshIssue({
                        kind: 'handshake-failed', severity: 'low',
                        endpoint: addr,
                        message: err instanceof Error ? err.message : String(err),
                        stack: err instanceof Error ? err.stack : undefined,
                    });
                });
            }).then(() => {
                if (TRACE_MESH) trace('mesh.listen', { addr });
            }).catch((err) => {
                this.reportMeshIssue({
                    kind: 'listen-failed', severity: 'low',
                    endpoint: addr,
                    message: err instanceof Error ? err.message : String(err),
                    stack: err instanceof Error ? err.stack : undefined,
                });
            }));
        }
        return Promise.allSettled(pending).then(() => {});
    }

    private async handleIncoming(transport: Transport, localListenAddress: NetworkAddress): Promise<void> {
        if (this.closed || this.dropping) { transport.close(); return; }
        this.opening.add(transport);
        try {
            const channel = await this.config.authenticator.authenticate(transport, 'responder');
            if (this.closed || this.dropping) { channel.close(); return; }

            const msg = await awaitMessage(channel, this.negotiationTimeoutMs);
            const decoded = decodeMessage(msg);
            if (decoded.type !== MSG_TYPE_CONTROL) {
                channel.close();
                return;
            }

            const ctrl = decodeControlPayload(decoded.payload);
            if (ctrl.ctrl !== CTRL_TOPIC_INTEREST) {
                channel.close();
                return;
            }

            const swarm = await this.evaluateTopicInterest(ctrl.topic, channel.remoteKeyId);
            if (swarm === undefined) {
                this.reportMeshIssue({
                    kind: 'topic-rejected', severity: 'low',
                    keyId: channel.remoteKeyId,
                    message: `no swarm accepted topic ${ctrl.topic}`,
                });
                if (TRACE_MESH) {
                    trace('mesh.topic reject', { topic: ctrl.topic, peer: channel.remoteKeyId, via: 'inbound' });
                }
                channel.send(encodeControlTopicReject(ctrl.topic));
                channel.close();
                return;
            }

            if (TRACE_MESH) {
                trace('mesh.topic accept', { topic: ctrl.topic, peer: channel.remoteKeyId, via: 'inbound' });
            }
            channel.send(encodeControlTopicAccept(ctrl.topic));
            const remoteEndpoint = transport.remoteAddress ?? localListenAddress;
            this.pool.add(channel, remoteEndpoint);
        } finally {
            this.opening.delete(transport);
        }
    }

    // --- control messages on established connections (for pool reuse) ---

    private registerPoolControlHandler(): void {
        this.pool.onControlMessage((_connKey, peerId, endpoint, payload) => {
            this.handlePoolControl(peerId, endpoint, payload).catch(() => {});
        });
    }

    private async handlePoolControl(peerId: KeyId, endpoint: NetworkAddress, payload: Uint8Array): Promise<void> {
        const ctrl = decodeControlPayload(payload);
        if (ctrl.ctrl !== CTRL_TOPIC_INTEREST) return;

        const conn = this.pool.get(peerId, endpoint);
        if (conn === undefined) return;

        const swarm = await this.evaluateTopicInterest(ctrl.topic, peerId);
        if (swarm !== undefined) {
            if (TRACE_MESH) trace('mesh.topic accept', { topic: ctrl.topic, peer: peerId, via: 'reuse' });
            conn.channel.send(encodeControlTopicAccept(ctrl.topic));
            swarm.adopt(peerId, endpoint);
        } else {
            if (TRACE_MESH) trace('mesh.topic reject', { topic: ctrl.topic, peer: peerId, via: 'reuse' });
            conn.channel.send(encodeControlTopicReject(ctrl.topic));
        }
    }
}
