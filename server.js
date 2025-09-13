const http = require('http');
const express = require('express');
const cors = require('cors');
const sockjs = require('sockjs');

const app = express();
app.use(cors());
app.use(express.json());
app.use(express.static('public'));

const server = http.createServer(app);

// Configurar SockJS
const sockjsServer = sockjs.createServer({
    sockjs_url: "https://cdn.jsdelivr.net/npm/sockjs-client@1/dist/sockjs.min.js",
    log: (severity, message) => {
        console.log(`[SockJS ${severity}]: ${message}`);
    }
});

// Almacén para clientes y suscripciones
const connectedClients = new Map();
const subscriptions = new Map();

// Buffer para acumular datos STOMP
const clientBuffers = new Map();

// Parsear frame STOMP
function parseStompFrame(data) {
    const nullIndex = data.indexOf('\x00');
    if (nullIndex === -1) {
        return null; // Frame incompleto
    }

    const frameData = data.substring(0, nullIndex);
    const lines = frameData.split('\n');

    const command = lines[0];
    const headers = {};
    let body = '';
    let i = 1;

    // Parsear headers
    for (; i < lines.length; i++) {
        if (lines[i] === '') break;
        const headerLine = lines[i];
        const colonIndex = headerLine.indexOf(':');
        if (colonIndex > -1) {
            const key = headerLine.substring(0, colonIndex).trim();
            const value = headerLine.substring(colonIndex + 1).trim();
            headers[key] = value;
        }
    }

    // Body (después de la línea vacía)
    if (i + 1 < lines.length) {
        body = lines.slice(i + 1).join('\n');
    }

    return {
        command,
        headers,
        body,
        remaining: data.substring(nullIndex + 1) // Datos restantes
    };
}

// Crear frame STOMP
function createStompFrame(command, headers = {}, body = '') {
    let frame = command + '\n';

    for (const [key, value] of Object.entries(headers)) {
        frame += key + ':' + value + '\n';
    }

    frame += '\n' + body + '\x00';
    return frame;
}

sockjsServer.on('connection', function (conn) {
    console.log('🔗 Cliente conectado:', conn.id);
    connectedClients.set(conn.id, conn);
    clientBuffers.set(conn.id, '');

    // Enviar CONNECTED inmediatamente
    const connectedFrame = createStompFrame('CONNECTED', {
        version: '1.2',
        server: 'nodejs-stomp-server',
        'heart-beat': '10000,10000'
    });

    conn.write(connectedFrame);
    console.log('✅ Enviado frame CONNECTED a cliente:', conn.id);

    conn.on('data', function (data) {
        try {
            const clientId = conn.id;
            let buffer = clientBuffers.get(clientId) + data;

            console.log('📩 Datos recibidos (', data.length, 'bytes):',
                data.replace(/[\x00-\x1F]/g, c => '\\x' + c.charCodeAt(0).toString(16).padStart(2, '0')));

            // Procesar todos los frames completos en el buffer
            let frame;
            while ((frame = parseStompFrame(buffer)) !== null) {
                console.log('📦 Frame STOMP completo:', frame.command);
                console.log('Headers:', frame.headers);
                console.log('Body:', frame.body.substring(0, 100) + (frame.body.length > 100 ? '...' : ''));

                processStompFrame(conn, frame);

                // Actualizar buffer con los datos restantes
                buffer = frame.remaining || '';
                clientBuffers.set(clientId, buffer);
            }

            clientBuffers.set(clientId, buffer);

        } catch (error) {
            console.error('❌ Error procesando datos STOMP:', error);
            console.error('Datos que causaron el error:',
                data.replace(/[\x00-\x1F]/g, c => '\\x' + c.charCodeAt(0).toString(16).padStart(2, '0')));
        }
    });

    // Función para procesar frames STOMP
    function processStompFrame(conn, frame) {
        const clientId = conn.id;

        switch (frame.command) {
            case 'CONNECT':
            case 'STOMP':
                console.log(`🔗 Cliente ${clientId} conectado con versión:`, frame.headers['accept-version']);
                // Ya enviamos CONNECTED, no hacer nada más
                break;

            case 'SUBSCRIBE':
                const subId = frame.headers.id || 'sub-' + Date.now();
                const destination = frame.headers.destination;

                if (!subscriptions.has(clientId)) {
                    subscriptions.set(clientId, new Map());
                }

                subscriptions.get(clientId).set(subId, destination);
                console.log(`📩 Cliente ${clientId} suscrito a ${destination} (id: ${subId})`);

                // Enviar confirmación de suscripción
                const subAckFrame = createStompFrame('MESSAGE', {
                    destination: destination,
                    subscription: subId,
                    'message-id': 'ack-' + Date.now()
                }, JSON.stringify({
                    status: 'subscribed',
                    topic: destination,
                    subscriptionId: subId
                }));
                setTimeout(() => {
                    conn.write(subAckFrame);
                }, 15000);

                break;

            case 'UNSUBSCRIBE':
                const unsubscribeId = frame.headers.id;
                if (subscriptions.has(clientId)) {
                    const wasDeleted = subscriptions.get(clientId).delete(unsubscribeId);
                    console.log(`📤 Cliente ${clientId} ${wasDeleted ? 'canceló' : 'intentó cancelar'} suscripción ${unsubscribeId}`);
                }
                break;

            case 'SEND':
                const sendDestination = frame.headers.destination;
                console.log(`📤 Mensaje para ${sendDestination} desde ${clientId}:`, frame.body);

                // Enviar a todos los suscriptores de este destino
                let recipientCount = 0;
                connectedClients.forEach((client, targetClientId) => {
                    if (subscriptions.has(targetClientId)) {
                        const clientSubs = subscriptions.get(targetClientId);
                        clientSubs.forEach((subDestination, subId) => {
                            if (subDestination === sendDestination) {
                                const messageFrame = createStompFrame('MESSAGE', {
                                    destination: sendDestination,
                                    subscription: subId,
                                    'message-id': 'msg-' + Date.now() + '-' + recipientCount,
                                    timestamp: new Date().toISOString(),
                                    from: clientId
                                }, frame.body);

                                client.write(messageFrame);
                                recipientCount++;
                                console.log(`   → Enviado a cliente ${targetClientId}, suscripción ${subId}`);
                            }
                        });
                    }
                });

                console.log(`   📨 Mensaje entregado a ${recipientCount} destinatarios`);
                break;

            case 'DISCONNECT':
                console.log(`👋 Cliente ${clientId} solicitó desconexión`);
                const receipt = frame.headers['receipt'];
                if (receipt) {
                    const receiptFrame = createStompFrame('RECEIPT', {
                        'receipt-id': receipt
                    });
                    conn.write(receiptFrame);
                }
                conn.end();
                break;

            case 'BEGIN':
            case 'COMMIT':
            case 'ABORT':
            case 'ACK':
            case 'NACK':
                console.log(`⚠️ Comando ${frame.command} recibido pero no implementado`);
                break;

            default:
                console.log('❌ Comando STOMP desconocido:', frame.command);
        }
    }

    conn.on('close', function () {
        console.log('❌ Cliente desconectado:', conn.id);
        connectedClients.delete(conn.id);
        subscriptions.delete(conn.id);
        clientBuffers.delete(conn.id);
    });
});

// Instalar handlers de SockJS
sockjsServer.installHandlers(server, { prefix: '/ws' });

// Endpoint HTTP para enviar mensajes
app.post('/send/:topic', (req, res) => {
    const { topic } = req.params;
    const message = req.body.message;
    const fullTopic = `/topic/${topic}`;

    if (!message) {
        return res.status(400).json({ error: 'Message is required' });
    }

    let recipients = 0;
    const messageBody = JSON.stringify({
        message: message,
        from: 'HTTP Server',
        timestamp: new Date().toISOString(),
        type: 'broadcast'
    });

    // Enviar a todos los suscriptores de este topic
    connectedClients.forEach((client, clientId) => {
        if (subscriptions.has(clientId)) {
            const clientSubs = subscriptions.get(clientId);
            clientSubs.forEach((subDestination, subId) => {
                if (subDestination === fullTopic) {
                    const messageFrame = createStompFrame('MESSAGE', {
                        destination: fullTopic,
                        subscription: subId,
                        'message-id': 'http-msg-' + Date.now() + '-' + recipients,
                        timestamp: new Date().toISOString()
                    }, messageBody);

                    client.write(messageFrame);
                    recipients++;
                }
            });
        }
    });

    res.json({
        success: true,
        topic: fullTopic,
        recipients: recipients,
        message: `Mensaje enviado a ${recipients} clientes`
    });
});

// Endpoints de información
app.get('/connections', (req, res) => {
    const clientCount = connectedClients.size;
    let subscriptionCount = 0;
    const clientInfo = [];

    connectedClients.forEach((client, clientId) => {
        const clientSubs = subscriptions.get(clientId) || new Map();
        clientInfo.push({
            id: clientId,
            subscriptions: Array.from(clientSubs.entries()).map(([id, topic]) => ({ id, topic })),
            subscriptionCount: clientSubs.size
        });
        subscriptionCount += clientSubs.size;
    });

    res.json({
        totalClients: clientCount,
        totalSubscriptions: subscriptionCount,
        clients: clientInfo
    });
});

app.get('/stats', (req, res) => {
    const stats = {
        connectedClients: connectedClients.size,
        totalSubscriptions: 0,
        topics: new Set(),
        clients: []
    };

    connectedClients.forEach((client, clientId) => {
        const clientSubs = subscriptions.get(clientId) || new Map();
        stats.totalSubscriptions += clientSubs.size;
        clientSubs.forEach(topic => {
            stats.topics.add(topic);
        });

        stats.clients.push({
            id: clientId,
            subscriptionCount: clientSubs.size,
            subscriptions: Array.from(clientSubs.values())
        });
    });

    res.json({
        ...stats,
        topics: Array.from(stats.topics)
    });
});

app.get('/', (req, res) => {
    res.sendFile(__dirname + '/public/index.html');
});

const PORT = process.env.PORT || 9999;
server.listen(PORT, () => {
    console.log(`🚀 Servidor STOMP ejecutándose en: http://localhost:${PORT}`);
    console.log(`📡 WebSocket STOMP disponible en: http://localhost:${PORT}/ws`);
    console.log(`📊 Estadísticas: http://localhost:9999/stats`);
    console.log(`🔌 Conexiones: http://localhost:9999/connections`);
});