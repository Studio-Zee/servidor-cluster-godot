/**
 * Servidor Backend Sincronizado via Redis Pub/Sub (Alta Disponibilidade Real)
 */
const WebSocket = require('ws');
const crypto = require('crypto');
const redis = require('redis');

// IMPORTANTE: Mantenha o IP do seu Acer Nitro
const REDIS_SERVER_IP = '192.168.3.109'; 

// Cliente principal do Redis para comandos normais
const redisClient = redis.createClient({ url: `redis://${REDIS_SERVER_IP}:6379` });
// Dois clientes adicionais dedicados EXCLUSIVAMENTE para o sistema de rádio (Pub/Sub)
const redisPublisher = redis.createClient({ url: `redis://${REDIS_SERVER_IP}:6379` });
const redisSubscriber = redis.createClient({ url: `redis://${REDIS_SERVER_IP}:6379` });

redisClient.on('error', (err) => console.error('Erro no Redis Client:', err));

const wss = new WebSocket.Server({ host: "0.0.0.0", port: 9090 });
let conexoesLocais = {};

(async () => {
    await redisClient.connect();
    await redisPublisher.connect();
    await redisSubscriber.connect();
    
    console.log("Conectado ao Redis centralizado e canais de sincronização ativos.");

    // O notebook fica "ouvindo" o canal de rádio global do jogo
    await redisSubscriber.subscribe('canal_multiplayer_global', (mensagem_do_radio) => {
        const pacote = JSON.parse(mensagem_do_radio);
        const { roomCode, messageObj, excludeUuid } = pacote;
        
        // Quando uma mensagem chega pelo rádio do Redis, nós enviamos para as conexões locais desta máquina
        const msgString = JSON.stringify(messageObj);
        for (const id in conexoesLocais) {
            if (id !== excludeUuid && conexoesLocais[id].room === roomCode) {
                if (conexoesLocais[id].readyState === WebSocket.OPEN) {
                    conexoesLocais[id].send(msgString);
                }
            }
        }
    });

    console.log("Servidor WebSocket pronto na porta 9090. Sincronização entre máquinas ativada!");
})();

wss.on('connection', (ws) => {
    ws.uuid = crypto.randomUUID();
    ws.room = null;
    conexoesLocais[ws.uuid] = ws;

    ws.send(JSON.stringify({ cmd: "joined_server", content: { uuid: ws.uuid } }));

    ws.on('message', async (message) => {
        const data = JSON.parse(message);
        const cmd = data.cmd;
        const content = data.content;

        switch (cmd) {
            case "create_room":
                const codigo = Math.random().toString(36).substring(2, 7).toUpperCase();
                const limite = content.max_players || 10;

                const novaSala = {
                    host: ws.uuid,
                    limite_jogadores: limite,
                    started: "false"
                };

                await redisClient.hSet(`sala:${codigo}`, novaSala);
                await redisClient.sAdd(`sala:${codigo}:jogadores`, ws.uuid);
                await redisClient.hSet(`sala:${codigo}:posicoes`, ws.uuid, JSON.stringify({ x: 0, y: 5, z: 0, r_y: 0 }));

                ws.room = codigo;
                console.log(`[+] Sala ${codigo} criada via Redis por ${ws.uuid}.`);

                ws.send(JSON.stringify({ cmd: "room_created", content: { code: codigo, is_host: true } }));
                ws.send(JSON.stringify({ cmd: "spawn_local_player", content: { player: { uuid: ws.uuid, x: 0, y: 5, z: 0 } } }));
                break;

            case "join_room":
                const salaCode = content.code.toUpperCase();
                const existeSala = await redisClient.exists(`sala:${salaCode}`);

                if (!existeSala) {
                    ws.send(JSON.stringify({ cmd: "error", content: { msg: "Sala não encontrada!" } }));
                    return;
                }

                const salaInfo = await redisClient.hGetAll(`sala:${salaCode}`);
                if (salaInfo.started === "true") {
                    ws.send(JSON.stringify({ cmd: "error", content: { msg: "A partida já começou!" } }));
                    return;
                }

                const numJogadores = await redisClient.sCard(`sala:${salaCode}:jogadores`);
                if (numJogadores >= parseInt(salaInfo.limite_jogadores)) {
                    ws.send(JSON.stringify({ cmd: "error", content: { msg: "A sala está cheia!" } }));
                    return;
                }

                ws.room = salaCode;
                await redisClient.sAdd(`sala:${salaCode}:jogadores`, ws.uuid);
                await redisClient.hSet(`sala:${salaCode}:posicoes`, ws.uuid, JSON.stringify({ x: 0, y: 5, z: 0, r_y: 0 }));

                console.log(`[>] Jogador ${ws.uuid} entrou na sala ${salaCode}`);

                ws.send(JSON.stringify({ cmd: "room_joined", content: { code: salaCode, is_host: false } }));

                // MÁGICA: Agora enviamos o aviso via rádio do Redis! O outro notebook vai ouvir e computar.
                await enviarBroadcastGlobal(salaCode, {
                    cmd: "spawn_new_player",
                    content: { player: { uuid: ws.uuid, x: 0, y: 5, z: 0 } }
                }, ws.uuid);

                const todosJogadores = await redisClient.sMembers(`sala:${salaCode}:jogadores`);
                const listaVeteranos = [];
                for (const id of todosJogadores) {
                    if (id !== ws.uuid) {
                        const posRaw = await redisClient.hGet(`sala:${salaCode}:posicoes`, id);
                        const pos = posRaw ? JSON.parse(posRaw) : { x: 0, y: 5, z: 0 };
                        listaVeteranos.push({ uuid: id, x: pos.x, y: pos.y, z: pos.z });
                    }
                }

                ws.send(JSON.stringify({ cmd: "spawn_network_players", content: { players: listaVeteranos } }));
                ws.send(JSON.stringify({ cmd: "spawn_local_player", content: { player: { uuid: ws.uuid, x: 0, y: 5, z: 0 } } }));
                break;

            case "reconnect_session":
                const oldUuid = content.old_uuid;
                const rCode = content.room_code.toUpperCase();

                // Pergunta ao Redis se esse jogador antigo realmente pertence a essa sala
                const existeJogador = await redisClient.sIsMember(`sala:${rCode}:jogadores`, oldUuid);

                if (existeJogador) {
                    // Remove o UUID temporário que o Node gerou nesta nova conexão física
                    delete conexoesLocais[ws.uuid];

                    // A nova conexão física agora herda o UUID e a sala que o jogador tinha no notebook que caiu!
                    ws.uuid = oldUuid;
                    ws.room = rCode;
                    conexoesLocais[oldUuid] = ws;

                    console.log(`[HA] MÁGICA DO FAILOVER: O jogador ${oldUuid} migrou com sucesso para esta instância na sala ${rCode}!`);

                    // Responde para a Godot que a sessão foi retomada
                    ws.send(JSON.stringify({ cmd: "session_resumed", content: { uuid: oldUuid } }));
                    
                    // Atualiza a rede avisando que o jogador está ativo de novo
                    await enviarBroadcastGlobal(rCode, {
                        cmd: "spawn_new_player",
                        content: { player: { uuid: oldUuid, x: 0, y: 5, z: 0 } }
                    }, oldUuid);
                } else {
                    ws.send(JSON.stringify({ cmd: "error", content: { msg: "Sessão expirada ou inválida." } }));
                }
                break;

            case "start_game":
                if (ws.room) {
                    const hostId = await redisClient.hGet(`sala:${ws.room}`, "host");
                    if (hostId === ws.uuid) {
                        await redisClient.hSet(`sala:${ws.room}`, "started", "true");
                        console.log(`[!] Partida iniciada na sala ${ws.room}`);
                        await enviarBroadcastGlobal(ws.room, { cmd: "start_game", content: {} });
                    }
                }
                break;

            case "position":
                if (ws.room) {
                    const dadosPosicao = {
                        uuid: ws.uuid,
                        x: content.x,
                        y: content.y,
                        z: content.z,
                        r_y: content.r_y
                    };
                    await redisClient.hSet(`sala:${ws.room}:posicoes`, ws.uuid, JSON.stringify(dadosPosicao));
                    
                    // Envia a movimentação 3D pelo rádio do Redis em tempo real
                    await enviarBroadcastGlobal(ws.room, {
                        cmd: "update_position",
                        content: dadosPosicao
                    }, ws.uuid);
                }
                break;
        }
    });

    ws.on('close', async () => {
        if (ws.room) {
            console.log(`[<] Jogador ${ws.uuid} desconectou fisicamente desta instância.`);
            delete conexoesLocais[ws.uuid];

            await redisClient.sRem(`sala:${ws.room}:jogadores`, ws.uuid);
            await redisClient.hDel(`sala:${ws.room}:posicoes`, ws.uuid);

            await enviarBroadcastGlobal(ws.room, {
                cmd: "player_disconnected",
                content: { uuid: ws.uuid }
            });

            const restantes = await redisClient.sCard(`sala:${ws.room}:jogadores`);
            if (restantes === 0) {
                await redisClient.del(`sala:${ws.room}`);
                await redisClient.del(`sala:${ws.room}:jogadores`);
                await redisClient.del(`sala:${ws.room}:posicoes`);
                console.log(`[-] Sala ${ws.room} limpa do Redis.`);
            }
        }
    });
});

/**
 * Função de Broadcast Atualizada para utilizar o Pub/Sub do Redis.
 * Agora, ao invés de mandar só para as conexões locais, nós publicamos no Redis 
 * e TODAS as instâncias escutam e replicam para seus respectivos jogadores locais.
 */
async function enviarBroadcastGlobal(roomCode, messageObj, excludeUuid = null) {
    const pacoteDeSincronizacao = {
        roomCode: roomCode,
        messageObj: messageObj,
        excludeUuid: excludeUuid
    };
    // Transmite o pacote na frequência do rádio do Redis
    await redisPublisher.publish('canal_multiplayer_global', JSON.stringify(pacoteDeSincronizacao));
}