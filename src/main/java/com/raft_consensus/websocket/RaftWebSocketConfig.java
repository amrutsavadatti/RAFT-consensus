package com.raft_consensus.websocket;

import org.springframework.context.annotation.Configuration;
import org.springframework.web.socket.config.annotation.EnableWebSocket;
import org.springframework.web.socket.config.annotation.WebSocketConfigurer;
import org.springframework.web.socket.config.annotation.WebSocketHandlerRegistry;

/**
 * Registers a plain WebSocket endpoint at /ws/state.
 * The frontend opens one connection per node and receives push updates.
 */
@Configuration
@EnableWebSocket
public class RaftWebSocketConfig implements WebSocketConfigurer {

    private final RaftWebSocketHandler handler;

    public RaftWebSocketConfig(RaftWebSocketHandler handler) {
        this.handler = handler;
    }

    @Override
    public void registerWebSocketHandlers(WebSocketHandlerRegistry registry) {
        registry.addHandler(handler, "/ws/state")
                .setAllowedOrigins("*");
    }
}
